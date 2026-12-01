"""清掉同一目录下重复的侧车行（.nfo / -poster.jpg）。

2026-12-01 改名时踩到：旧侧车重登记 + nfo_gen 已写过新侧车 → 同一目录出现
两条同名 .nfo。teldrive 树上按名字去重看不出来（同一个路径），但 PG 里是
两行、两条消息，属于隐性的重复占位。

只删 .nfo / -poster.jpg，且每组保留最早创建的那条；视频文件不动。
"""
import subprocess

SQL = """
select parent_id, name, count(*) c from files
where status='active' and kind='file'
  and (name like '%.nfo' or name like '%poster.jpg')
group by parent_id, name having count(*) > 1
"""

DEL = """
delete from files where id in (
  select id from (
    select id, row_number() over (partition by parent_id, name order by created_at) rn
    from files where status='active' and kind='file'
      and (name like '%.nfo' or name like '%poster.jpg')
  ) t where rn > 1
) returning name
"""


def main():
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-F", "|", "-c", SQL],
                       capture_output=True, text=True)
    rows = [l for l in r.stdout.strip().splitlines() if l]
    print("  重复侧车组: %d" % len(rows))
    for l in rows[:10]:
        print("   ", l[:90])
    if not rows:
        return
    d = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-c", DEL], capture_output=True, text=True)
    print("  已删重复行:", (d.stdout or d.stderr).strip().replace("\n", " ; ")[:200])


if __name__ == "__main__":
    main()
