"""Compare only the workspace settings and dependency closure a product builds."""
import json
import subprocess
import sys
import tomllib


def read(ref, path):
    data = subprocess.check_output(["git", "show", f"{ref}:{path}"])
    return tomllib.loads(data.decode())


def inputs(ref, product):
    root = read(ref, "Cargo.toml")
    workspace = root["workspace"]
    deps = workspace.get("dependencies", {})
    profiles = root.get("profile", {})
    if product == "rust":
        profiles.pop("node", None)
    members = ["live"] if product == "rust" else ["live", "node"]
    inherited = {}
    for member in members:
        manifest = read(ref, f"crates/{member}/Cargo.toml")
        for section in ("dependencies", "build-dependencies"):
            for name, dep in manifest.get(section, {}).items():
                if isinstance(dep, dict) and dep.get("workspace"):
                    inherited[name] = deps[name]

    # Cargo disambiguates dependencies by version (and sometimes source).
    packages = read(ref, "Cargo.lock")["package"]
    pending = ["sqlive-rs" if product == "rust" else "sqlive-node"]
    closure = {}
    while pending:
        dep = pending.pop()
        if dep in closure:
            continue
        parts = dep.split(" ", 2)
        matches = [p for p in packages if p["name"] == parts[0]
                   and (len(parts) < 2 or p["version"] == parts[1])
                   and (len(parts) < 3 or p.get("source") == parts[2].strip("()"))]
        if len(matches) != 1:
            raise ValueError(f"cannot resolve {dep} in {ref}:Cargo.lock")
        closure[dep] = matches[0]
        pending.extend(matches[0].get("dependencies", []))

    return [workspace.get("package"), inherited, profiles, closure,
            workspace.get("resolver"), root.get("patch"), root.get("replace")]


product, base = sys.argv[1:]
print(json.dumps(inputs(base, product) != inputs("HEAD", product)))
