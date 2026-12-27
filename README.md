# PeerSync

Decentralized LAN messaging and **parallel multi-source chunked file sharing**, written in Python for the Parallel and Distributed Computing Lab.

- Specification and phases: [DEVELOPMENT_PLAN.md](DEVELOPMENT_PLAN.md)
- Rules for building it with Claude: [CLAUDE.md](CLAUDE.md)

> **Status:** under development. The current phase is shown in the Status line of the plan. The terminal version, the window version and the benchmarks work.

## Requirements
- Python 3.10 or newer (`py --version`)
- Tkinter (included with the python.org Windows installer)
- `matplotlib`, used only for benchmark charts: `py -m pip install matplotlib`

## Running PeerSync
Start the first node, then start others and point them at any node that is already running. Every node needs its own name, folder and, on one computer, its own port:

```
py main.py --name A --port 5001 --dir nodes/A
py main.py --name B --port 5002 --dir nodes/B --connect 127.0.0.1:5001
py main.py --name C --port 5003 --dir nodes/C --connect 127.0.0.1:5001
```

On other computers, use the address of the first one, for example `--connect 192.168.1.5:5001`. The nodes then find each other by themselves. If a connection breaks, for example because the Wi-Fi drops, a node tries to connect again for about two minutes. Windows may ask once whether Python may use the network: allow it for private networks.

### In a window
Add `--ui gui` to any of these commands. The window shows the peers, the chat, the files and the downloads:

- **Send a message:** choose the receiver next to *To:* (or click a peer), type and press Enter. The line then shows when the message was delivered.
- **Share a file:** press *Share a file…*.
- **Download a file:** select it and press *Download*, or double-click it. Below the progress bar, a coloured bar shows how many chunks each peer has sent.

Closing the window also stops the node.

### In the terminal
| Command | What it does |
|---|---|
| `/peers` | list the connected peers |
| `/all <text>` | send a message to everyone |
| `/msg <name or ID> <text>` | send a private message; a name with spaces needs quotes: `/msg "Ali Khan" hello` |
| `/share <path>` | share a file |
| `/files` | list the files you share and the files you can download |
| `/get <file ID>` | download a file from all peers that have it; the first characters of the ID are enough |
| `/transfers` | list your downloads |
| `/help`, `/quit` | show the commands, leave |

### Files and options
Files in the node's `shared` and `downloads` folders are shared at startup. New downloads are saved in `downloads`, and details are written to `node.log`. `--upload-limit 5MB` limits what the node sends per second, and `py main.py --help` lists all options.

## Checking the network between laptops
All laptops must be in the same Wi-Fi or hotspot. Close PeerSync, then start the same command on each of them, with the addresses of all:

```
py -m bench.netcheck                                        shows the address of this computer
py -m bench.netcheck 192.168.1.5 192.168.1.6 192.168.1.7    tests all pairs, in both directions
```

If it ends with `RESULT: FAIL`, it says which direction is blocked. Usual reasons:
- **Firewall:** in Windows, open *Allow an app through Windows Firewall* and allow Python for private networks. The Wi-Fi must be set to *Private network*.
- **The Wi-Fi keeps its devices apart**, as many campus networks do. Use a phone hotspot instead.

## Benchmarks
Close other programs first. Don't plug the power cable in or out during the run, because the results can't be compared then.

| Purpose | Command |
|---|---|
| Try everything with tiny files (about 20 s) | `py -m bench.run_matrix --quick` |
| All experiments, 5 times each (about 45 minutes) | `py -m bench.run_matrix` |
| Only some of them, added to the existing results | `py -m bench.run_matrix --experiments E1 E5 --append` |
| Draw the charts and print the tables | `py -m bench.plot` |

The results are in `results/raw`, the charts in `results/charts`. The experiments E1–E7 are described in the plan (§12). They need about 2 GB of free space.

## Running the tests
From the project folder:

| Purpose | Command |
|---|---|
| Quick check (skips slow tests) | `py -m tests.run_gate --fast` |
| Full suite | `py -m tests.run_gate` |
| One gate | `py -m tests.run_gate --only G1` |
| Phase gate | `py -m tests.run_gate --repeat 5` |

The runner fails a run if any test fails, hangs past its timeout, leaves a socket or file open, uses `@expectedFailure`, or lacks a gate ID in its docstring. It ends with a `GATE SUMMARY` block to copy into the gate log in the plan.

## Layout
```
peersync/   the application (protocol, node, features, ui/)
tests/      gate tests, helpers.py and run_gate.py
bench/      benchmark scripts
results/    benchmark CSVs and charts
main.py     entry point
```
