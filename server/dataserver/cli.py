"""命令行：初始化、建用户、重置密码、刷新目录。

  dataserver create-user admin --admin [--tier advanced] [--password-file f]
  dataserver set-password admin [--password-file f]
  dataserver refresh-catalog
  dataserver list-users
"""
import argparse
import getpass
import sys
import time

from . import auth, db
from .catalog import CATALOG


def _password(args) -> tuple[str, bool]:
    """返回 (密码, 是否自动生成)。"""
    if args.password_file:
        return open(args.password_file).read().strip(), False
    if args.generate or not sys.stdin.isatty():
        return auth.random_password(), True
    pw = getpass.getpass("密码：")
    if pw != getpass.getpass("再输一次："):
        sys.exit("两次输入不一致")
    return pw, False


def main(argv=None):
    p = argparse.ArgumentParser(prog="dataserver")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create-user")
    c.add_argument("username")
    c.add_argument("--admin", action="store_true")
    c.add_argument("--tier", default="advanced")
    c.add_argument("--display-name", default="")
    c.add_argument("--password-file")
    c.add_argument("--generate", action="store_true", help="自动生成密码并打印")
    s = sub.add_parser("set-password")
    s.add_argument("username")
    s.add_argument("--password-file")
    s.add_argument("--generate", action="store_true")
    sub.add_parser("refresh-catalog")
    sub.add_parser("list-users")
    args = p.parse_args(argv)

    db.init()
    con = db.connect()
    if args.cmd == "create-user":
        pw, gen = _password(args)
        if err := auth.check_password_strength(pw):
            sys.exit(err)
        con.execute("INSERT INTO users(username, password_hash, display_name, is_admin, tier, created_at) "
                    "VALUES (?,?,?,?,?,?)", (args.username, auth.hash_password(pw), args.display_name,
                                             int(args.admin), args.tier, time.time()))
        db.audit(con, None, "user.create", args.username, {"via": "cli", "admin": args.admin})
        print(f"已创建用户 {args.username}" + (f"，密码：{pw}" if gen else ""))
    elif args.cmd == "set-password":
        pw, gen = _password(args)
        if err := auth.check_password_strength(pw):
            sys.exit(err)
        n = con.execute("UPDATE users SET password_hash = ?, sess_ver = sess_ver + 1 WHERE username = ?",
                        (auth.hash_password(pw), args.username)).rowcount
        if not n:
            sys.exit("用户不存在")
        db.audit(con, None, "user.reset_password", args.username, {"via": "cli"})
        print("密码已更新" + (f"：{pw}" if gen else ""))
    elif args.cmd == "refresh-catalog":
        t0 = time.time()
        cat = CATALOG.refresh()
        print(f"已扫描 {len(cat['datasets'])} 个数据集，用时 {time.time() - t0:.1f} 秒")
    elif args.cmd == "list-users":
        for r in con.execute("SELECT username, tier, is_admin, is_active FROM users ORDER BY username"):
            print(f"{r['username']:20} {r['tier']:10} {'admin' if r['is_admin'] else '':6} "
                  f"{'' if r['is_active'] else '停用'}")


if __name__ == "__main__":
    main()
