#!/usr/bin/env python3
import sys
import os
import re
import subprocess
import argparse

def parse_gprof_call_graph(gprof_output):
    """
    Parses gprof call graph output and reconstructs stack call paths with call counts.
    """
    lines = gprof_output.splitlines()
    call_graph_started = False

    func_info = {}
    func_by_name = {}

    current_entry = None
    callers = []
    callees = []

    for line in lines:
        if "Call graph" in line:
            call_graph_started = True
            continue
        if not call_graph_started:
            continue
        if "Index by function name" in line:
            break

        if line.startswith("-------------"):
            if current_entry:
                func_info[current_entry['id']] = {
                    'name': current_entry['name'],
                    'callers': callers,
                    'callees': callees
                }
            current_entry = None
            callers = []
            callees = []
            continue

        # Primary entry line, e.g. "[1] 100.0 0.05 0.05 100 main [1]"
        m_primary = re.search(r'^\s*\[(\d+)\]\s+[\d\.]+\s+[\d\.]+\s+[\d\.]+\s+(?:(\d+)\s+)?([a-zA-Z0-9_]+)', line)
        if m_primary:
            func_id = int(m_primary.group(1))
            name = m_primary.group(3)
            current_entry = {'id': func_id, 'name': name}
            func_by_name[func_id] = name
            continue

        # Parent line
        m_parent = re.search(r'^\s*[\d\.]+\s+[\d\.]+\s+(\d+)/(?:\d+)\s+([a-zA-Z0-9_]+)\s+\[(\d+)\]', line)
        if m_parent and not current_entry:
            count = int(m_parent.group(1))
            parent_id = int(m_parent.group(3))
            callers.append((parent_id, count))
            continue

        # Child line
        m_child = re.search(r'^\s*[\d\.]+\s+[\d\.]+\s+(\d+)/(?:\d+)\s+([a-zA-Z0-9_]+)\s+\[(\d+)\]', line)
        if m_child and current_entry:
            count = int(m_child.group(1))
            child_id = int(m_child.group(3))
            callees.append((child_id, count))
            continue

    if current_entry:
        func_info[current_entry['id']] = {
            'name': current_entry['name'],
            'callers': callers,
            'callees': callees
        }

    folded_paths = {}

    def walk_paths(func_id, current_stack, visited):
        if func_id not in func_info or func_id in visited:
            return
        info = func_info[func_id]
        new_stack = current_stack + [info['name']]

        callees = info['callees']
        if not callees:
            path_str = ";".join(new_stack)
            folded_paths[path_str] = folded_paths.get(path_str, 0) + 1
            return

        for child_id, count in callees:
            if child_id in func_info:
                path_str = ";".join(new_stack + [func_info[child_id]['name']])
                folded_paths[path_str] = folded_paths.get(path_str, 0) + max(1, count)
                walk_paths(child_id, new_stack, visited | {func_id})

    roots = [fid for fid, info in func_info.items() if not info['callers'] or info['name'] in ('main', 'worker_run', 'main_test')]
    if not roots and func_info:
        roots = list(func_info.keys())

    for root_id in roots:
        walk_paths(root_id, [], set())

    return folded_paths

def profile_executable(binary, args, output_svg, title="Flame Graph"):
    binary = os.path.abspath(binary)
    output_svg = os.path.abspath(output_svg)
    profile_dir = os.path.dirname(binary)
    os.makedirs(profile_dir, exist_ok=True)
    gmon_file = os.path.join(profile_dir, "gmon.out")
    print(f"[*] Running profiled executable: {binary} {' '.join(args)}")
    if os.path.exists(gmon_file):
        os.remove(gmon_file)

    cmd = [binary] + args
    subprocess.run(cmd, check=True, cwd=profile_dir)

    if not os.path.exists(gmon_file):
        print("[-] Error: gmon.out was not produced. Make sure binary was compiled with -pg.")
        sys.exit(1)

    print("[*] Processing gprof profile data...")
    gprof_res = subprocess.run(["gprof", "-b", binary, gmon_file], capture_output=True, text=True, check=True)

    folded_paths = parse_gprof_call_graph(gprof_res.stdout)

    folded_file = binary + ".folded"
    with open(folded_file, 'w') as f:
        for path, count in folded_paths.items():
            f.write(f"{path} {count}\n")

    script_dir = os.path.dirname(os.path.abspath(__file__))
    flamegraph_pl = os.path.join(script_dir, "..", "FlameGraph", "flamegraph.pl")

    os.makedirs(os.path.dirname(output_svg), exist_ok=True)
    with open(output_svg, "w") as svg_file:
        res = subprocess.run(["perl", flamegraph_pl, f"--title={title}", folded_file], stdout=svg_file, capture_output=True, text=True)
    if res.returncode == 0:
        print(f"[+] Flame Graph successfully generated: {output_svg}")
    else:
        print(f"[-] Error generating SVG with flamegraph.pl: {res.stderr}")
        sys.exit(1)

def main():
    parser = argparse.ArgumentParser(description="Generate Flame Graph using gprof")
    parser.add_argument("--binary", required=True, help="Path to binary compiled with -pg")
    parser.add_argument("--output", required=True, help="Output SVG filename")
    parser.add_argument("--title", default="Flame Graph", help="Title for the Flame Graph")
    parser.add_argument("args", nargs=argparse.REMAINDER, help="Arguments for the binary")

    args = parser.parse_args()
    profile_executable(args.binary, args.args, args.output, args.title)

if __name__ == '__main__':
    main()
