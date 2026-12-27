# PeerSync

Decentralized LAN messaging and **parallel multi-source chunked file sharing**, written in Python for the Parallel and Distributed Computing Lab.

- Specification and phases: [DEVELOPMENT_PLAN.md](DEVELOPMENT_PLAN.md)
- Rules for building it with Claude: [CLAUDE.md](CLAUDE.md)

> **Status:** under development. The current phase is shown in the Status line of the plan. The terminal version, the window version and the benchmarks work.

## How it works
Every computer runs the same program, and there is no server. All nodes are connected to each other. To download a file, a node fetches different chunks of it from several others at the same time:

```mermaid
graph LR
  A((Node A)) <-->|control| B((Node B))
  A <-->|control| C((Node C))
  B <-->|control| C
  D((Node D)) <-->|control| A
  D <-->|control| B
  D <-->|control| C
  A ==>|data: chunks| D
  B ==>|data: chunks| D
  C ==>|data: chunks| D
```

There is one thread for each source, and all threads take their next chunk from one shared queue. So a faster source automatically delivers more, and if a source fails, the others take over its chunks.

| Document | What is in it |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | diagrams of the network, the layers of a node, joining, and the parallel download |
| [Decision records](docs/adr/README.md) | why it is built this way, and what we rejected |
| [workflow.html](docs/workflow.html) | an animated download to play with. GitHub shows only its code: open the file from your copy of the project in a browser |
| [Development plan](DEVELOPMENT_PLAN.md) | the full specification, all tests and their results |

## Requirements
- Python 3.10 or newer (`py --version`)
- Tkinter for the window (included with the python.org Windows installer)
- `matplotlib`, used only for benchmark charts: `py -m pip install matplotlib`

## Running PeerSync
Start the first node, then start others and point them at any node that is already running. Every node needs its own name, folder and, on one computer, its own port:

```
py main.py --name A --port 5001 --dir nodes/A
py main.py --name B --port 5002 --dir nodes/B --connect 127.0.0.1:5001
py main.py --name C --port 5003 --dir nodes/C --connect 127.0.0.1:5001
```

This is the way to start several nodes on one computer, or the terminal version. For the window on your own computer there is an easier way, see [below](#in-a-window).

On other computers, use the address of the first one, for example `--connect 192.168.1.5:5001`. The nodes then find each other by themselves. If a connection breaks, for example because the Wi-Fi drops, a node tries to connect again for about two minutes. Windows may ask once whether Python may use the network: allow it for private networks.

### In a window
```
py main.py --ui gui
```

The first time, it asks for your name and the folder for your downloads. This profile stays on your computer; there is no account and no password. Then type the address of one person who is already online, or press *Start as the first person* and give the others your address. It is always at the bottom left of the window. From the second start on, *Join again* does it with one click.

![The window during a download from three people](docs/images/window.png)

A file is a grid of squares, one for each piece. From every person who is sending, a cable runs to the file, and each square gets the colour of the person who sent that piece. So you can see how several people send one file at the same time. The squares fill in the order in which pieces arrive.

- **Send a message:** click *Everyone* or a person, type and press Enter. Below the message you see when it was delivered.
- **Share a file:** press *Share a file*.
- **Download a file:** click it and press *Download*, or double-click it.
- **Speed** shows whether more senders were really faster, and the message delay of each person.
- **Settings** changes your name, port, folder and upload limit, and switches between light and dark.

The profile is saved in the folder `PeerSync` in your user folder. If you open a second window on the same computer, it is a second person: it uses the folder `PeerSync-2`, with its own name, downloads and log. If you add `--ui gui` to a command with `--name`, the window opens at once and uses no profile. Closing the window also stops the node.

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

### With several laptops
One computer downloads and measures, up to four others send. All need the same version of the project and mains power.

1. Test the network first, see [above](#checking-the-network-between-laptops).
2. On the computer that measures, with the number of other laptops:
   ```
   py -m bench.laptops measure 3
   ```
3. On each of the others, with the address of that computer:
   ```
   py -m bench.laptops source 192.168.1.5
   ```

The rest happens by itself, and the programs end when everything is measured. The laptops create the test files themselves, so nothing has to be copied. To try it first with tiny files, use `measure 3 --quick`. Afterwards, `py -m bench.plot` draws extra charts for the laptops, `…_multi_pc.png`.

## Limitations
PeerSync is made for a small group in a trusted local network.

**Security**
- **No encryption.** Someone who can record the network traffic can read messages and files, private messages too.
- **No login.** A node believes the name and ID that another program sends. So a program in the same network can pretend to be another peer and receive its private messages.
- The SHA-256 checks make sure that you get exactly the file you selected. They don't tell you who offered it, or whether it is safe to open.

**Network**
- It works only inside one local network (IPv4), not over the internet.
- A new node needs the address of one running node. It finds the others through that one.
- Every node is connected to every other one, so the number of connections grows quickly with the number of nodes.

**Files and messages**
- A node shares a file only after it has all of it. Unfinished downloads aren't passed on.
- If everyone who sends a file is lost, for example because the Wi-Fi is off, the download waits up to two minutes for them and then goes on. If they stay away longer, or PeerSync is closed, it starts again from the beginning.
- People who join, or come back, during a download only help with it if everyone else who was sending is gone.
- A file can have up to about 16 GB.
- Messages aren't stored. A peer that is offline doesn't get them later.

**Measurements**
- All results so far come from one computer, with every node as its own process. Measurements with several laptops are still to come.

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
bench/      benchmark scripts and the network check
docs/       architecture, diagrams and decision records
results/    benchmark CSVs and charts
main.py     entry point
```
