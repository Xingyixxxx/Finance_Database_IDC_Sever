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
    k = sub.add_parser("key-add", help="添加 Tushare 密钥（从文件读，避免出现在命令历史里）")
    k.add_argument("name")
    k.add_argument("--token-file", required=True)
    k.add_argument("--rate", type=int, default=480)
    k.add_argument("--note", default="")
    kp = sub.add_parser("key-probe", help="检验密钥能用哪些接口（缺省全部）")
    kp.add_argument("names", nargs="*")
    sub.add_parser("key-list")
    u = sub.add_parser("update", help="排队一次增量更新（由 updater 服务执行）")
    u.add_argument("groups", nargs="*")
    u.add_argument("--days", type=int, default=10)
    fe = sub.add_parser("fetch", help="排队补拉指定数据集")
    fe.add_argument("names", nargs="+")
    fe.add_argument("--start")
    ue = sub.add_parser("update-enable", help="打开/关闭定时更新")
    ue.add_argument("state", choices=["on", "off"])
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
    elif args.cmd == "key-add":
        token = open(args.token_file).read().strip()
        con.execute("INSERT INTO tushare_keys(name, token, rate, note, created_at) VALUES (?,?,?,?,?)",
                    (args.name, token, args.rate, args.note, time.time()))
        db.audit(con, None, "key.add", args.name, {"via": "cli", "rate": args.rate})
        print(f"已添加密钥 {args.name}（…{token[-4:]}），用 key-probe 检验")
    elif args.cmd == "key-probe":
        import json as _json
        from . import updater
        from .web.updates import _tsdb_keys
        tk = _tsdb_keys()
        for r in updater.keys(con, enabled_only=False):
            if args.names and r["name"] not in args.names:
                continue
            res = tk.probe(r["token"])
            con.execute("UPDATE tushare_keys SET probe=?, checked_at=? WHERE id=?",
                        (_json.dumps(res, ensure_ascii=False), time.time(), r["id"]))
            print(r["name"], tk.summarize(res))
    elif args.cmd == "key-list":
        from . import updater
        for r in updater.keys(con, enabled_only=False):
            print(f"{r['id']:3} {r['name']:16} …{r['token'][-4:]} rate={r['rate']} "
                  f"{'启用' if r['enabled'] else '停用'} 检验={'是' if r['probe'] else '否'}")
    elif args.cmd in ("update", "fetch"):
        from . import updater
        a = {"groups": args.groups, "days": args.days} if args.cmd == "update" else \
            {"names": args.names, "start": args.start}
        rid = updater.enqueue(con, args.cmd, "manual", a)
        print(f"已排队 #{rid}")
    elif args.cmd == "update-enable":
        from . import updater
        s = updater.settings(con)
        s["enabled"] = args.state == "on"
        updater.save_settings(con, s)
        print("定时更新已" + ("启用" if s["enabled"] else "关闭"), s)
    elif args.cmd == "list-users":
        for r in con.execute("SELECT username, tier, is_admin, is_active FROM users ORDER BY username"):
            print(f"{r['username']:20} {r['tier']:10} {'admin' if r['is_admin'] else '':6} "
                  f"{'' if r['is_active'] else '停用'}")


if __name__ == "__main__":
    main()
