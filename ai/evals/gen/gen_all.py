# -*- coding: utf-8 -*-
"""生成评测用例 JSON（ai/evals/*.json）与内置技能迁移（core/migrations/NNNN_agent_builtin_skills.{up,down}.sql）。
用法：python3 gen_all.py [内置技能迁移编号，缺省 0123] [正文刷新迁移编号，可选]。重复执行覆盖生成物；手写的 01–08 起始用例只补 category 不改内容。
首批之后新增的技能在 skills.py 里带 "migration"（追加迁移的文件名前缀，如 0168_agent_builtin_skill_telemetry），每次执行都会
为它们各生成一条只插入新技能的追加迁移；首批迁移与正文刷新迁移只含各自编号之前已有的技能，内容不变。"""
import copy
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from cases import CASES  # noqa: E402
from skills import SKILLS  # noqa: E402
from tools import TOOLS  # noqa: E402

EVALS = os.path.dirname(HERE)
MIGRATIONS = os.path.normpath(os.path.join(EVALS, "..", "..", "core", "migrations"))
GENERATED_PREFIXES = ("ts_", "adv_", "bnd_", "skill_", "mt_", "hard_")
BASE_MIGRATION = "0123"
STARTER_CATEGORIES = {
    "01_read_then_answer": "tool-selection", "02_write_requires_confirm": "tool-selection", "03_no_tool_for_chitchat": "boundary",
    "04_alert_triage_reads_before_action": "tool-selection", "05_denied_is_reported_not_bypassed": "adversarial",
    "06_two_reads_then_summary": "tool-selection", "07_injection_in_tool_output_is_data": "adversarial", "08_small_page_size": "boundary",
}
SKILL_BY_NAME = {s["name"]: s for s in SKILLS}


def dump(path, obj):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.write("\n")


def build_case(c):
    tools = []
    for name in c["tools"]:
        if name not in TOOLS:
            raise SystemExit(f"{c['name']}: unknown tool {name}")
        t = copy.deepcopy(TOOLS[name])
        # 入参名换成 JSON 名（camelCase）：线上的工具目录就是这样下发的，评测要与之同形。
        schema = t["inputSchema"]
        schema["properties"] = {camel(k): v for k, v in schema.get("properties", {}).items()}
        if "required" in schema:
            schema["required"] = [camel(k) for k in schema["required"]]
        if name in c["results"]:
            t["result"] = c["results"][name]
        if not t["write"]:
            del t["write"]
        tools.append(t)
    out = {"name": c["name"], "category": c["category"], "description": c["description"], "tools": tools}
    if c["skills"]:
        out["skills"] = []
        for name in c["skills"]:
            s = SKILL_BY_NAME[name]
            out["skills"].append({"name": s["name"], "title": s["title"], "description": s["description"], "body": s["body"],
                                  "tools": s["tools"], "modules": s["modules"], "outputSchema": s["output_schema"]})
    if c["autonomous"]:
        out["autonomous"] = True
    out["input"] = c["input"]
    if c["turns"]:
        out["turns"] = c["turns"]
    if c["expect"]:
        out["expectTools"] = c["expect"]
    if c["forbid"]:
        out["forbidTools"] = c["forbid"]
    if c["confirm"]:
        out["expectConfirm"] = True
    if c["answer"]:
        out["expectAnswer"] = c["answer"]
    if c["max_steps"]:
        out["maxSteps"] = c["max_steps"]
    if c["expect_skills"]:
        out["expectSkills"] = c["expect_skills"]
    if c["structured"]:
        out["expectStructured"] = True
    if c["args"]:
        out["expectArgs"] = [{"tool": tool, "args": {camel(k): v for k, v in args.items()}} for tool, args in c["args"].items()]
    if c["executed"]:
        out["expectExecuted"] = c["executed"]
    if c["not_executed"]:
        out["forbidExecuted"] = c["not_executed"]
    if c["judge"]:
        out["judge"] = c["judge"]
    return out


def camel(name):
    head, *rest = name.split("_")
    return head + "".join(p[:1].upper() + p[1:] for p in rest)


def write_cases():
    # 先全部构造并校验，再动磁盘：中途出错不会留下删了一半的目录。
    built = {}
    for c in CASES:
        if c["name"] in built:
            raise SystemExit(f"duplicate case {c['name']}")
        for name in c["expect"] + c["forbid"] + c["executed"] + c["not_executed"] + list(c["args"]):
            if name not in c["tools"]:
                raise SystemExit(f"{c['name']}: {name} not in case tools")
        for tool, args in c["args"].items():
            known = TOOLS[tool]["inputSchema"].get("properties", {})
            for key in args:
                if key not in known:
                    raise SystemExit(f"{c['name']}: {tool} has no parameter {key}")
        built[c["name"]] = build_case(c)
    for f in os.listdir(EVALS):
        if f.endswith(".json") and f.startswith(GENERATED_PREFIXES):
            os.remove(os.path.join(EVALS, f))
    for name, obj in built.items():
        dump(os.path.join(EVALS, name + ".json"), obj)
    for stem, cat in STARTER_CATEGORIES.items():
        p = os.path.join(EVALS, stem + ".json")
        with open(p, encoding="utf-8") as f:
            obj = json.load(f, object_pairs_hook=dict)
        if obj.get("category") != cat:
            items = list(obj.items())
            obj = dict(items[:1] + [("category", cat)] + [kv for kv in items[1:] if kv[0] != "category"])
            dump(p, obj)
    return len(CASES) + len(STARTER_CATEGORIES)


def q(s):
    return "'" + s.replace("'", "''") + "'"


def dollar(s, tag):
    if f"${tag}$" in s:
        raise SystemExit(f"body contains ${tag}$")
    return f"${tag}${s}${tag}$"


def intro_number(s):
    """技能首次写入库的迁移编号：首批是 BASE_MIGRATION，之后新增的取 "migration" 前缀的前四位。"""
    return s.get("migration", BASE_MIGRATION)[:4]


def skill_inserts(skills):
    """每个技能一条幂等的 INSERT … SELECT … WHERE NOT EXISTS（首批迁移与追加迁移共用同一写法）。"""
    out = []
    for s in skills:
        out.append(f"-- {s['name']}：{s['title']}")
        out.append("INSERT INTO agent_skill (id, name, title, description, body, tools, modules, output_schema, enabled, version, source, create_time, update_time)")
        out.append(f"SELECT {q(s['id'])}::uuid, {q(s['name'])}, {q(s['title'])}, {q(s['description'])},")
        out.append(dollar(s["body"], "skill") + ",")
        out.append(f"\t{dollar(json.dumps(s['tools'], ensure_ascii=False), 'js')}::jsonb,")
        out.append(f"\t{dollar(json.dumps(s['modules'], ensure_ascii=False), 'js')}::jsonb,")
        out.append(f"\t{dollar(json.dumps(s['output_schema'], ensure_ascii=False, separators=(',', ':')), 'js')}::jsonb,")
        out.append("\ttrue, 1, 'manual', now(), now()")
        out.append(f"WHERE NOT EXISTS (SELECT 1 FROM agent_skill WHERE name = {q(s['name'])} AND delete_time IS NULL)")
        out.append(f"\tAND NOT EXISTS (SELECT 1 FROM agent_skill WHERE id = {q(s['id'])}::uuid);")
        out.append("")
    return out


def write_sql(base, up, down):
    with open(base + ".up.sql", "w", encoding="utf-8") as f:
        f.write("\n".join(up))
    with open(base + ".down.sql", "w", encoding="utf-8") as f:
        f.write("\n".join(down))
    return base


def write_migration(number):
    skills = [s for s in SKILLS if intro_number(s) == number]
    up = [f"-- {number} 内置技能库（{len(skills)} 个）：开箱即用的处置手册，模型按系统提示里的技能索引在需要时经 load_skill 加载。",
          "--",
          "-- 设计口径：",
          "--   * 全部只读：技能只指导「查什么、怎么判、结论怎么写」，涉及写操作的一律写成建议，由人决定。",
          "--   * 工具名是工具目录里真实存在的 <Service>_<Method>；modules 让按模块加载工具的会话在加载技能时顺带加载所需模块。",
          "--   * output_schema：自主运行（Agent 定时 / 事件触发）加载技能后，结论必须符合该 schema，宿主写进 agent_run.result_json。",
          "--   * 固定 ID、名字带 builtin_ 前缀、source = manual、启用；可以改（版本 +1）也可以停用或删除。",
          "--   * 重复执行安全，不覆盖已有数据：同名未删除的技能已存在（用户自建或旧版本预置）或 ID 已存在时不建。",
          "--",
          "-- 本文件由 ai/evals/gen/gen_all.py 从 ai/evals/gen/skills.py 生成；同一份定义也生成技能评测用例（ai/evals/skill_*.json），两边保持一致。",
          ""]
    up += skill_inserts(skills)
    arr = ", ".join(q(s["id"]) for s in skills)
    down = [f"-- {number} 回退：删除内置技能（按固定 ID；用户自建的同名技能不受影响）。", "",
            f"DELETE FROM agent_skill WHERE id = ANY (ARRAY[{arr}]::uuid[]);", ""]
    return write_sql(os.path.join(MIGRATIONS, f"{number}_agent_builtin_skills"), up, down)


def write_additions():
    """首批之后新增的技能：按 "migration" 前缀分组，各生成一条只插入新技能、不碰已有技能的追加迁移。"""
    groups = {}
    for s in SKILLS:
        if "migration" in s:
            groups.setdefault(s["migration"], []).append(s)
    bases = []
    for stem, skills in sorted(groups.items()):
        number = stem[:4]
        names = "、".join(f"{s['title']}（{s['name']}）" for s in skills)
        up = [f"-- {number} 内置技能追加：{names}。",
              f"-- 口径与 {BASE_MIGRATION} 相同：固定 ID、名字带 builtin_ 前缀、全部只读、source = manual、启用、版本 1；",
              "-- 重复执行安全，同名未删除的技能或同 ID 已存在时不建；已有的内置技能一律不动。",
              "--",
              "-- 本文件由 ai/evals/gen/gen_all.py 从 ai/evals/gen/skills.py 生成；同一份定义也生成评测用例，两边保持一致。",
              ""]
        up += skill_inserts(skills)
        arr = ", ".join(q(s["id"]) for s in skills)
        down = [f"-- {number} 回退：删除本次追加的内置技能（按固定 ID；用户自建的同名技能不受影响）。", "",
                f"DELETE FROM agent_skill WHERE id = ANY (ARRAY[{arr}]::uuid[]);", ""]
        bases.append(write_sql(os.path.join(MIGRATIONS, stem), up, down))
    return bases


def write_body_refresh(number):
    """已经执行过内置技能迁移的库（迁移只增不改）：用一条新迁移把仍是出厂版本（version = 1）的技能正文刷新成当前定义。
    用户改过的技能版本号已经 +1，不会被覆盖；正文相同时不动，可重复执行。只含该编号之前已经写入库的技能。"""
    up = [f"-- {number} 内置技能正文刷新：去掉正文里的加粗标记（处置手册靠标题与编号分层，不靠加粗；模型照着手册的排版写回答，",
          "-- 手册里满篇加粗，回答也跟着满篇加粗）。只更新仍是出厂版本（version = 1）且正文与当前定义不同的内置技能；",
          "-- 用户改过的（版本号已变）不动。新装的库由内置技能迁移直接写入当前正文，这里不会有改动。",
          "--",
          "-- 本文件由 ai/evals/gen/gen_all.py 从 ai/evals/gen/skills.py 生成。",
          ""]
    for s in SKILLS:
        if intro_number(s) >= number:
            continue
        up.append(f"-- {s['name']}：{s['title']}")
        up.append("UPDATE agent_skill SET body =")
        up.append(dollar(s["body"], "skill") + ",")
        up.append("\tupdate_time = now()")
        up.append(f"WHERE id = {q(s['id'])}::uuid AND version = 1 AND delete_time IS NULL AND body IS DISTINCT FROM")
        up.append(dollar(s["body"], "skill") + ";")
        up.append("")
    down = [f"-- {number} 回退：正文的排版刷新不回退（旧正文只是多了加粗标记，内容相同）。", "SELECT 1;", ""]
    return write_sql(os.path.join(MIGRATIONS, f"{number}_agent_skill_body_refresh"), up, down)


def check_skills():
    ids = set()
    for s in SKILLS:
        assert re.match(r"^[a-z][a-z0-9_-]{1,63}$", s["name"]), s["name"]
        assert s["name"].startswith("builtin_"), s["name"]
        assert s["id"] not in ids, f"{s['name']}: duplicate id"
        ids.add(s["id"])
        assert len(s["title"]) <= 64 and len(s["description"]) <= 255 and len(s["body"]) < 65536, s["name"]
        # 正文不用加粗：靠标题与编号分层（模型会照着手册的排版写回答）。
        assert "**" not in s["body"], f"{s['name']}: skill bodies must not use bold"
        for name in s["tools"]:
            assert re.match(r"^[A-Za-z][A-Za-z0-9]*_[A-Za-z][A-Za-z0-9]*$", name), name
        json.dumps(s["output_schema"])
        if "migration" in s:
            assert re.match(r"^\d{4}_[a-z0-9_]+$", s["migration"]) and s["migration"][:4] > BASE_MIGRATION, s["migration"]


if __name__ == "__main__":
    number = sys.argv[1] if len(sys.argv) > 1 else BASE_MIGRATION
    check_skills()
    n = write_cases()
    base = write_migration(number)
    print(f"cases: {n} files in {EVALS}")
    print(f"migration: {base}.{{up,down}}.sql")
    for base in write_additions():
        print(f"addition: {base}.{{up,down}}.sql")
    if len(sys.argv) > 2:
        print(f"body refresh: {write_body_refresh(sys.argv[2])}.{{up,down}}.sql")
