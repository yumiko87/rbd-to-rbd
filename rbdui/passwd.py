"""CLI tool to manage rbd-ui operator accounts ('rbd-ui-passwd')."""
import argparse
import getpass
import sys

from . import auth


def _prompt_password(name):
    p1 = getpass.getpass("Password for %s (12-128 chars): " % name)
    p2 = getpass.getpass("Repeat password: ")
    if p1 != p2:
        raise auth.PolicyError("passwords do not match")
    return auth.check_password(name, p1)


def main(argv=None):
    p = argparse.ArgumentParser(prog="rbd-ui-passwd", description="Manage rbd-ui accounts")
    p.add_argument("--users-file", default=auth.DEFAULT_USERS)
    sub = p.add_subparsers(dest="cmd", required=True)

    for cmd in ("add", "passwd", "remove"):
        sp = sub.add_parser(cmd)
        sp.add_argument("username")
        if cmd in ("add", "passwd"):
            sp.add_argument("--password", default=None, help="Non-interactive password (testing/automation)")
    sub.add_parser("list")

    args = p.parse_args(argv)
    try:
        try:
            users = auth.load_users(args.users_file)
        except auth.UsersFileError as e:
            if e.missing and args.cmd in ("add", "list"):
                users = {}
            else:
                sys.stderr.write("ERROR: %s\n" % e.message)
                return 1

        if args.cmd == "list":
            for name in sorted(users):
                rec = users[name]
                print("%-24s created=%s changed=%s" % (name, rec["created"], rec["changed"]))
            return 0

        name = auth.check_name(args.username)
        if args.cmd == "add":
            if name in users:
                sys.stderr.write("ERROR: user %r already exists (use passwd)\n" % name)
                return 1
            pw = auth.check_password(name, args.password) if args.password is not None else _prompt_password(name)
            users[name] = auth.new_record(pw)
            auth.save_users(args.users_file, users)
            print("Added user %s" % name)
            return 0

        if args.cmd == "passwd":
            if name not in users:
                sys.stderr.write("ERROR: unknown user %r\n" % name)
                return 1
            pw = auth.check_password(name, args.password) if args.password is not None else _prompt_password(name)
            users[name] = auth.new_record(pw, created=users[name].get("created"))
            auth.save_users(args.users_file, users)
            print("Updated password for %s" % name)
            return 0

        if args.cmd == "remove":
            if name not in users:
                sys.stderr.write("ERROR: unknown user %r\n" % name)
                return 1
            del users[name]
            auth.save_users(args.users_file, users)
            print("Removed user %s" % name)
            return 0
    except auth.PolicyError as e:
        sys.stderr.write("ERROR: %s\n" % e)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
