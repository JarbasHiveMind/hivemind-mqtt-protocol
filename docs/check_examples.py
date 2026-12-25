"""Compare the README and docs/ with the source. Standard library only."""
import ast
import json
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "hivemind_mqtt_protocol" / "__init__.py"
TREE = ast.parse(SOURCE.read_text(encoding="utf-8"))
PAGES = {str(p.relative_to(ROOT)): p.read_text(encoding="utf-8")
         for p in [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]}

# methods of hivemind-core and paho that the pages name
EXTERNAL = {"decode", "handle_message", "handle_new_client", "loop_forever"}
# (constant, page, text that must state its value)
CONSTANTS = [
    ("_DEFAULT_IDLE_TIMEOUT", "docs/security.md", "({} by default)"),
    ("_UNKNOWN_KEY_MAX", "docs/architecture.md", "at most {} such keys"),
    ("_STOP_TIMEOUT", "docs/architecture.md", "at most {} seconds for the broker"),
    ("_UNKNOWN_KEY_WINDOW", "docs/architecture.md", "one database read in each second"),
]

errors = []
checked = {}


def check(kind, ok, message):
    checked[kind] = checked.get(kind, 0) + 1
    if not ok:
        errors.append(f"{kind}: {message}")


def cfg_key(node):
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == "_cfg"):
        return node.args[0].value


def module_constants():
    return {n.targets[0].id: n.value.value for n in TREE.body
            if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant)}


def config_defaults():
    """key -> default, read from each use of self._cfg()."""
    constants = module_constants()

    def value(node):
        if isinstance(node, ast.Constant):
            return node.value
        return constants[node.id]

    found = {}
    for node in ast.walk(TREE):
        key = cfg_key(node)
        if key:
            if len(node.args) == 2:
                found[key] = value(node.args[1])
            else:
                found.setdefault(key, None)
    for node in ast.walk(TREE):  # self._cfg(key) or default
        if isinstance(node, ast.BoolOp) and cfg_key(node.values[0]):
            found[cfg_key(node.values[0])] = value(node.values[1])
    for func in ast.walk(TREE):  # v = self._cfg(key); v if v is not None else default
        if not isinstance(func, ast.FunctionDef):
            continue
        names = {n.targets[0].id: cfg_key(n.value) for n in ast.walk(func)
                 if isinstance(n, ast.Assign) and cfg_key(n.value)}
        for node in ast.walk(func):
            if (isinstance(node, ast.IfExp) and isinstance(node.test, ast.Compare)
                    and isinstance(node.test.left, ast.Name) and node.test.left.id in names):
                found[names[node.test.left.id]] = value(node.orelse)
    return found


def cell(key, default):
    if key == "client_id":
        return "derived"
    if key == "client_id_suffix":
        return "`$HOSTNAME`, else the machine name"
    if default is None or default == "":
        return "none"
    if isinstance(default, bool):
        return f"`{str(default).lower()}`"
    return f"`{default}`"


def check_config_tables(defaults):
    for page in ("README.md", "docs/reference.md"):
        rows = dict(re.findall(r"^\| `([a-z_]+)` \| ([^|]+?) \|", PAGES[page], re.M))
        for key, shown in rows.items():
            expected = cell(key, defaults[key]) if key in defaults else "no such key"
            check("key default", shown == expected,
                  f"{page} {key}: page {shown}, source {expected}")
        if page == "docs/reference.md":
            check("key set", set(rows) == set(defaults),
                  f"{page}: {sorted(set(rows) ^ set(defaults))}")


def topic_templates():
    """method name -> (topic without a namespace, topic with one)."""
    templates = {}
    for func in ast.walk(TREE):
        if isinstance(func, ast.FunctionDef) and func.name in ("in_topic", "out_topic",
                                                              "status_topic"):
            returns = sorted((n for n in ast.walk(func) if isinstance(n, ast.Return)),
                             key=lambda n: n.lineno)
            namespaced, plain = (n.value.values for n in returns)

            def render(parts, base):
                out = ""
                for part in parts:
                    if isinstance(part, ast.Constant):
                        out += part.value
                    elif isinstance(part.value, ast.Call):
                        out += base
                    else:
                        out += "<key>"
                return out

            templates[func.name] = (render(plain, "<prefix>"),
                                    render(namespaced, "<prefix>/<namespace>"))
    return templates


def check_topics(prefix):
    templates = topic_templates()
    for label, name in (("Satellite to server", "in_topic"),
                        ("Server to satellite", "out_topic"),
                        ("Presence, retained", "status_topic")):
        plain, namespaced = templates[name]
        row = f"| {label} | `{plain}` | `{namespaced}` |"
        check("topic row", row in PAGES["docs/reference.md"], f"missing {row}")
    leaves = {plain.rsplit("/", 1)[1] for plain, _ in templates.values()}
    for page, text in PAGES.items():
        for leaf in re.findall(rf"{prefix}/(?:<access key>|<server name>|my-key)/(\w+)", text):
            check("topic mention", leaf in leaves, f"{page}: unknown topic leaf {leaf}")


def check_blocks(defaults, entry_point):
    messages = []  # one regex for each LOG.<level>() message
    for node in ast.walk(TREE):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name) and node.func.value.id == "LOG"):
            message = node.args[0]
            parts = message.values if isinstance(message, ast.JoinedStr) else [message]
            messages.append("".join(re.escape(p.value) if isinstance(p, ast.Constant)
                                    else ".+" for p in parts))
    for page, text in PAGES.items():
        for lang, body in re.findall(r"^```(\w+)\n(.*?)^```", text, re.M | re.S):
            if lang == "json":
                transports = json.loads(body)["network_protocol"]
                check("entry point", list(transports) == [entry_point],
                      f"{page}: {list(transports)}")
                unknown = set(transports.get(entry_point, {})) - set(defaults)
                check("json keys", not unknown, f"{page}: {sorted(unknown)}")
            elif lang == "text":
                for line in body.splitlines():
                    check("log line", any(re.fullmatch(m, line) for m in messages),
                          f"{page}: no source message gives {line!r}")
            elif lang == "python":
                try:
                    compile(body, page, "exec")
                    check("python block", True, "")
                except SyntaxError as error:
                    check("python block", False, f"{page}: {error}")


def check_names():
    defined = {n.name for n in ast.walk(TREE) if isinstance(n, ast.FunctionDef)}
    for page, text in PAGES.items():
        for name in re.findall(r"`(\w+)\(\)`", text):
            check("method", name in defined | EXTERNAL, f"{page}: {name}() is not defined")
    constants = module_constants()
    for name, page, template in CONSTANTS:
        value = constants[name]
        if name == "_UNKNOWN_KEY_WINDOW":
            ok = value == 1.0 and template in PAGES[page]
        else:
            ok = template.format(int(value)) in PAGES[page]
        check("constant", ok, f"{page} does not state {name} = {value}")


def check_index():
    linked = set(re.findall(r"\]\(([a-z-]+\.md)\)", PAGES["docs/index.md"]))
    pages = {Path(p).name for p in PAGES if p.startswith("docs/")} - {"index.md"}
    check("index", linked == pages, f"docs/index.md: {sorted(linked ^ pages)}")


def main():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    (entry_point,) = project["entry-points"]["hivemind.network.protocol"]
    check("entry point", f"`{entry_point}`" in PAGES["README.md"], "README.md does not name it")
    defaults = config_defaults()
    check_config_tables(defaults)
    check_topics(defaults["topic_prefix"])
    check_blocks(defaults, entry_point)
    check_names()
    check_index()
    print(f"config keys in the source: {len(defaults)}")
    print("compared: " + ", ".join(f"{kind} {n}" for kind, n in sorted(checked.items())))
    for error in errors:
        print(error)
    print(f"differences: {len(errors)}")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
