"""File-backed two-cluster Ceph RBD simulator for '--demo' mode and automated tests.

Supports real binary image files, immutable snapshots, extent-level diff calculation,
streaming export-diff | import-diff wire format, active watchers, ceph fsid/df, and rbd du.
"""
import configparser
import json
import os
import shutil
import struct
import sys
import uuid

EXTENT = 65536  # 64 KiB extent granularity for diff simulation
DIFF_MAGIC = b"RBDDIFF1"


def _meta_path(sim_dir):
    return os.path.join(sim_dir, "meta.json")


def _load_meta(sim_dir):
    with open(_meta_path(sim_dir), encoding="utf-8") as f:
        return json.load(f)


def _save_meta(sim_dir, meta):
    p = _meta_path(sim_dir)
    tmp = "%s.tmp.%d" % (p, os.getpid())
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, sort_keys=True)
    os.replace(tmp, p)


def _safe(pool, image):
    return "%s__%s" % (pool, image)


def _img_file(sim_dir, pool, image):
    return os.path.join(sim_dir, "data", _safe(pool, image) + ".bin")


def _snap_file(sim_dir, pool, image, snap):
    return os.path.join(sim_dir, "snaps", "%s__%s.bin" % (_safe(pool, image), snap))


def init_cluster(sim_dir, fsid=None, pools=None):
    os.makedirs(os.path.join(sim_dir, "data"), exist_ok=True)
    os.makedirs(os.path.join(sim_dir, "snaps"), exist_ok=True)
    fsid = fsid or str(uuid.uuid4())
    pool_map = {}
    for name, max_avail in (pools or {"volumes": 100 * 1024 ** 3}).items():
        pool_map[name] = {"max_avail": int(max_avail)}
    meta = {"fsid": fsid, "pools": pool_map, "images": {}}
    _save_meta(sim_dir, meta)
    conf_path = os.path.join(sim_dir, "ceph.conf")
    with open(conf_path, "w", encoding="utf-8") as f:
        f.write("[global]\nfsid = %s\nsim_dir = %s\n" % (fsid, sim_dir))
    return conf_path


def create_image(sim_dir, pool, image, size_bytes, initial_data=None, watchers=None, features=None):
    meta = _load_meta(sim_dir)
    if pool not in meta["pools"]:
        meta["pools"][pool] = {"max_avail": 100 * 1024 ** 3}
    spec = "%s/%s" % (pool, image)
    fpath = _img_file(sim_dir, pool, image)
    with open(fpath, "wb") as f:
        if initial_data:
            f.write(initial_data[:size_bytes])
            if len(initial_data) < size_bytes:
                f.seek(size_bytes - 1)
                f.write(b"\x00")
        elif size_bytes > 0:
            f.seek(size_bytes - 1)
            f.write(b"\x00")
    meta["images"][spec] = {
        "id": uuid.uuid4().hex[:12],
        "pool": pool,
        "image": image,
        "size": int(size_bytes),
        "format": 2,
        "features": list(features if features is not None else ["layering", "exclusive-lock", "object-map", "fast-diff"]),
        "watchers": list(watchers or []),
        "snaps": {},
        "next_snap_id": 1,
    }
    _save_meta(sim_dir, meta)


def write_bytes(sim_dir, pool, image, offset, data):
    fpath = _img_file(sim_dir, pool, image)
    with open(fpath, "r+b") as f:
        f.seek(offset)
        f.write(data)


def read_bytes(sim_dir, pool, image):
    fpath = _img_file(sim_dir, pool, image)
    with open(fpath, "rb") as f:
        return f.read()


def set_watchers(sim_dir, pool, image, watchers):
    meta = _load_meta(sim_dir)
    spec = "%s/%s" % (pool, image)
    if spec not in meta["images"]:
        raise KeyError(spec)
    meta["images"][spec]["watchers"] = list(watchers)
    _save_meta(sim_dir, meta)


def get_watchers(sim_dir, pool, image):
    meta = _load_meta(sim_dir)
    spec = "%s/%s" % (pool, image)
    return list(meta["images"].get(spec, {}).get("watchers") or [])


def _used_bytes(fpath):
    if not os.path.exists(fpath):
        return 0
    used = 0
    with open(fpath, "rb") as f:
        while True:
            blk = f.read(EXTENT)
            if not blk:
                break
            if any(blk):
                used += len(blk)
    return used


def _sim_dir_from_conf(conf_path):
    cp = configparser.ConfigParser()
    cp.read(conf_path, encoding="utf-8")
    return cp.get("global", "sim_dir")


def _parse_spec(spec):
    snap = None
    if "@" in spec:
        spec, snap = spec.split("@", 1)
    if "/" in spec:
        pool, image = spec.split("/", 1)
    else:
        pool, image = "rbd", spec
    return pool, image, snap


def _compute_diff(sim_dir, pool, image, snap_name, from_snap=None):
    meta = _load_meta(sim_dir)
    spec = "%s/%s" % (pool, image)
    if spec not in meta["images"]:
        raise RuntimeError("no such image %s" % spec)
    img = meta["images"][spec]
    if snap_name not in img["snaps"]:
        raise RuntimeError("no such snapshot %s@%s" % (spec, snap_name))
    s2_file = _snap_file(sim_dir, pool, image, snap_name)
    s2_size = img["snaps"][snap_name]["size"]

    s1_file = None
    s1_size = 0
    if from_snap:
        if from_snap not in img["snaps"]:
            raise RuntimeError("no such from-snap %s@%s" % (spec, from_snap))
        s1_file = _snap_file(sim_dir, pool, image, from_snap)
        s1_size = img["snaps"][from_snap]["size"]

    extents = []
    f2 = open(s2_file, "rb")
    f1 = open(s1_file, "rb") if s1_file else None
    try:
        off = 0
        while off < s2_size:
            ln = min(EXTENT, s2_size - off)
            b2 = f2.read(ln)
            if f1 and off < s1_size:
                b1 = f1.read(ln)
                if len(b1) < len(b2):
                    b1 = b1 + b"\x00" * (len(b2) - len(b1))
            else:
                b1 = b"\x00" * len(b2)
            if b2 != b1:
                exists = "true" if any(b2) else "false"
                extents.append({"offset": off, "length": len(b2), "exists": exists})
            off += ln
    finally:
        f2.close()
        if f1:
            f1.close()
    return extents, s2_file, s2_size


def cli_ceph(argv):
    if "--version" in argv:
        print("ceph version 19.2.0 (sim)")
        return 0
    conf = None
    args = []
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("--conf", "--id", "--keyring"):
            if a == "--conf" and i + 1 < len(argv):
                conf = argv[i + 1]
            i += 2
            continue
        args.append(a)
        i += 1
    if not conf or not os.path.isfile(conf):
        sys.stderr.write("unable to open conf file %r\n" % conf)
        return 1
    sim_dir = _sim_dir_from_conf(conf)
    meta = _load_meta(sim_dir)
    cmd = args[0] if args else ""
    if cmd == "fsid":
        print(meta["fsid"])
        return 0
    if cmd == "health":
        print(json.dumps({"status": "HEALTH_OK"}))
        return 0
    if cmd == "df":
        pools = []
        for pname, pinfo in meta["pools"].items():
            used = 0
            for spec, im in meta["images"].items():
                if im["pool"] == pname:
                    used += _used_bytes(_img_file(sim_dir, pname, im["image"]))
            pools.append({
                "name": pname,
                "stats": {
                    "bytes_used": used,
                    "stored": used,
                    "max_avail": pinfo["max_avail"],
                    "percent_used": round(used * 100.0 / max(pinfo["max_avail"], 1), 2),
                },
            })
        print(json.dumps({"pools": pools}))
        return 0
    sys.stderr.write("unsupported simulated ceph command: %r\n" % args)
    return 1


def cli_rbd(argv):
    if "--version" in argv:
        print("rbd version 19.2.0 (sim)")
        return 0
    conf = None
    pool_flag = None
    from_snap = None
    size_flag = None
    fmt = None
    pos = []
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("--conf", "--id", "--keyring"):
            if a == "--conf" and i + 1 < len(argv):
                conf = argv[i + 1]
            i += 2
        elif a in ("-p", "--pool"):
            pool_flag = argv[i + 1]
            i += 2
        elif a == "--from-snap":
            from_snap = argv[i + 1]
            i += 2
        elif a == "--size":
            size_flag = argv[i + 1]
            i += 2
        elif a == "--format":
            fmt = argv[i + 1]
            i += 2
        elif a in ("-l", "--long", "--no-progress", "--whole-object"):
            i += 1
        else:
            pos.append(a)
            i += 1

    if not conf or not os.path.isfile(conf):
        sys.stderr.write("unable to open conf file %r\n" % conf)
        return 1
    sim_dir = _sim_dir_from_conf(conf)
    meta = _load_meta(sim_dir)
    if not pos:
        return 2
    sub = pos[0]

    if sub == "ls":
        pool = pool_flag or "rbd"
        if pool not in meta["pools"]:
            sys.stderr.write("rbd: pool %r does not exist\n" % pool)
            return 2
        out_rows = []
        for spec, im in sorted(meta["images"].items()):
            if im["pool"] == pool:
                out_rows.append({"image": im["image"], "id": im["id"], "size": im["size"], "format": im["format"]})
        print(json.dumps(out_rows))
        return 0

    if sub == "info":
        pool, image, snap = _parse_spec(pos[1])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            sys.stderr.write("rbd: error opening image %s: (2) No such file or directory\n" % image)
            return 2
        im = meta["images"][spec]
        sz = im["snaps"][snap]["size"] if snap and snap in im["snaps"] else im["size"]
        print(json.dumps({
            "name": image,
            "id": im["id"],
            "size": sz,
            "objects": max(1, (sz + 4194303) // 4194304),
            "order": 22,
            "object_size": 4194304,
            "format": im["format"],
            "features": im["features"],
        }))
        return 0

    if sub == "status":
        pool, image, _ = _parse_spec(pos[1])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            sys.stderr.write("rbd: error opening image %s: (2) No such file or directory\n" % image)
            return 2
        print(json.dumps({"watchers": meta["images"][spec]["watchers"]}))
        return 0

    if sub == "du":
        pool, image, _ = _parse_spec(pos[1])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            return 2
        im = meta["images"][spec]
        used = _used_bytes(_img_file(sim_dir, pool, image))
        print(json.dumps({"images": [{"name": image, "provisioned_size": im["size"], "used_size": used}]}))
        return 0

    if sub == "create":
        pool, image, _ = _parse_spec(pos[1])
        sz_s = (size_flag or "0").rstrip("Bb")
        create_image(sim_dir, pool, image, int(sz_s))
        return 0

    if sub == "rm":
        pool, image, _ = _parse_spec(pos[1])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            sys.stderr.write("rbd: error opening image %s: (2) No such file or directory\n" % image)
            return 2
        del meta["images"][spec]
        _save_meta(sim_dir, meta)
        fp = _img_file(sim_dir, pool, image)
        if os.path.exists(fp):
            os.unlink(fp)
        return 0

    if sub == "resize":
        pool, image, _ = _parse_spec(pos[1])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            return 2
        new_sz = int((size_flag or "0").rstrip("Bb"))
        fp = _img_file(sim_dir, pool, image)
        with open(fp, "r+b") as f:
            f.truncate(new_sz)
        meta["images"][spec]["size"] = new_sz
        _save_meta(sim_dir, meta)
        return 0

    if sub == "snap":
        action = pos[1]
        pool, image, snap = _parse_spec(pos[2])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            sys.stderr.write("rbd: error opening image %s: (2) No such file or directory\n" % image)
            return 2
        im = meta["images"][spec]
        if action == "ls":
            rows = [{"id": s["id"], "name": n, "size": s["size"]} for n, s in im["snaps"].items()]
            print(json.dumps(rows))
            return 0
        if action == "create":
            if snap in im["snaps"]:
                sys.stderr.write("rbd: failed to create snapshot: (17) File exists\n")
                return 17
            sf = _snap_file(sim_dir, pool, image, snap)
            shutil.copyfile(_img_file(sim_dir, pool, image), sf)
            sid = im.get("next_snap_id", 1)
            im["next_snap_id"] = sid + 1
            im["snaps"][snap] = {"id": sid, "size": im["size"]}
            _save_meta(sim_dir, meta)
            return 0
        if action == "rm":
            if snap not in im["snaps"]:
                sys.stderr.write("rbd: snapshot %r does not exist\n" % snap)
                return 2
            del im["snaps"][snap]
            _save_meta(sim_dir, meta)
            sf = _snap_file(sim_dir, pool, image, snap)
            if os.path.exists(sf):
                os.unlink(sf)
            return 0

    if sub == "diff":
        pool, image, snap = _parse_spec(pos[1])
        try:
            extents, _, _ = _compute_diff(sim_dir, pool, image, snap, from_snap=from_snap)
        except RuntimeError as e:
            sys.stderr.write("rbd: %s\n" % e)
            return 2
        print(json.dumps(extents))
        return 0

    if sub == "export-diff":
        pool, image, snap = _parse_spec(pos[1])
        try:
            extents, s2_file, s2_size = _compute_diff(sim_dir, pool, image, snap, from_snap=from_snap)
        except RuntimeError as e:
            sys.stderr.write("rbd: %s\n" % e)
            return 2
        hdr = json.dumps({"snap": snap, "from_snap": from_snap, "size": s2_size, "extents": extents}).encode("utf-8")
        out_bin = sys.stdout.buffer
        out_bin.write(DIFF_MAGIC)
        out_bin.write(struct.pack(">I", len(hdr)))
        out_bin.write(hdr)
        with open(s2_file, "rb") as f2:
            for ext in extents:
                if ext["exists"] == "true":
                    f2.seek(ext["offset"])
                    out_bin.write(f2.read(ext["length"]))
        out_bin.flush()
        return 0

    if sub == "import-diff":
        pool, image, _ = _parse_spec(pos[2])
        spec = "%s/%s" % (pool, image)
        if spec not in meta["images"]:
            sys.stderr.write("rbd: error opening image %s: (2) No such file or directory\n" % image)
            return 2
        im = meta["images"][spec]
        if im["watchers"]:
            sys.stderr.write("rbd: destination image has active watchers\n")
            return 16
        in_bin = sys.stdin.buffer
        magic = in_bin.read(len(DIFF_MAGIC))
        if magic != DIFF_MAGIC:
            sys.stderr.write("rbd: invalid diff stream\n")
            return 22
        hdr_len = struct.unpack(">I", in_bin.read(4))[0]
        hdr = json.loads(in_bin.read(hdr_len).decode("utf-8"))
        snap = hdr["snap"]
        f_snap = hdr.get("from_snap")
        if f_snap and f_snap not in im["snaps"]:
            sys.stderr.write("rbd: missing from-snap %s on destination\n" % f_snap)
            return 2
        if snap in im["snaps"]:
            sys.stderr.write("rbd: snapshot %s already exists on destination\n" % snap)
            return 17
        fp = _img_file(sim_dir, pool, image)
        with open(fp, "r+b") as f:
            if hdr["size"] != im["size"]:
                f.truncate(hdr["size"])
                im["size"] = hdr["size"]
            for ext in hdr["extents"]:
                f.seek(ext["offset"])
                if ext["exists"] == "true":
                    data = in_bin.read(ext["length"])
                    if len(data) != ext["length"]:
                        sys.stderr.write("rbd: truncated diff stream\n")
                        return 5
                    f.write(data)
                else:
                    f.write(b"\x00" * ext["length"])
            f.flush()
        sf = _snap_file(sim_dir, pool, image, snap)
        shutil.copyfile(fp, sf)
        sid = im.get("next_snap_id", 1)
        im["next_snap_id"] = sid + 1
        im["snaps"][snap] = {"id": sid, "size": im["size"]}
        _save_meta(sim_dir, meta)
        return 0

    sys.stderr.write("unsupported simulated rbd command: %r\n" % pos)
    return 1


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("rbd", "ceph"):
        sys.stderr.write("usage: python -m rbdui.sim rbd|ceph ...\n")
        return 2
    tool = sys.argv[1]
    if tool == "rbd":
        return cli_rbd(sys.argv[2:])
    return cli_ceph(sys.argv[2:])


if __name__ == "__main__":
    sys.exit(main())
