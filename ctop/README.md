# ctop

ctop is a curses display of what every Crucible upstairs on the system is
doing.  It gets its data from the `up-status` DTrace probe.

It shows information similar to `cmon dtrace`, but in one tool that updates
in place.  DTrace needs privileges, so start ctop with them (`pfexec ctop`)
or run it as root.

## The table

Example output:

```
ctop - Unix timestamp: 1790785550

     PID  SESSION DS0 DS1 DS2    NEXTJOB DELTA EXTL RECD RECN
>   2100 aaaa1111 ACT ACT ACT      30223   710    0    0    0▇▇▇▆▅▄▃▂▁▁▁▁▁▂▃▄▅
    2101 bbbb2222 ACT ACT ACT      11600    40    0    0    0▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁
    2102 cccc3333 ACT ACT ACT      11095     5    0    0    0▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁▁

[up/down: Move | 's': Scale | 'c': Color | 'q': Quit]  scale: all  *=stale [1/3]
```

There is one row per upstairs session sorted by pid.  The table is redrawn
once a second.

The first two columns can hold a marker:

| mark | meaning |
|---|---|
| `>` | the cursor is on this row |
| `*` | nothing has been heard from this session for five seconds |

A session that goes quiet for thirty seconds is dropped from the table.

The sparkline on the right is that session's recent job rate, one column per
sample, newest on the right.  It takes whatever width after we have printed
all our columns.

The downstairs states in `DS0`, `DS1` and `DS2` are colored by their state.
`c` toggles color.

| color | states |
|---|---|
| green | `ACT` |
| yellow | `WQ`, `REC`, `LRR`, `LR`, `RPC`, `RPL`, `OFL` |
| red | `FLT`, `NF`, `DIS` |
| dark gray | `NEW`, `DAV` |

Any state ctop does not know is drawn without color.

## Control Keys

| key | |
|---|---|
| up, down | move the cursor |
| `s` | switch what the sparklines are measured against |
| `c` | turn the downstairs state colors off and on |
| `d` | show the selected session's history full screen, and back |
| Esc | back from the detail view |

A session that sends nothing for thirty seconds is removed from the table.

The sparkline on the right shows the session's recent job rate, one column
per sample, with the newest on the right.  It uses whatever width is left
after the other columns.

The line under the timestamp is blank while records are arriving.  Before the
first record it says ctop is waiting for dtrace output.  If the dtrace command
stops, it says why, and ctop keeps running so you can read the last state of
the table.  If the command failed, the error is printed again when you quit.

## Keys

| key | action |
|---|---|
| up, down | move the cursor |
| `s` | change what the sparklines are measured against |
| `d` | show the selected session's history full screen, or go back |
| Esc | go back from the detail view |
| `q`, Ctrl-C | quit |

## Sparkline scale

`s` toggles how we scale every sparkline.  Both start at zero and differ in
what a full height bar means:

- `scale: all` measures every row against the busiest sample on
  screen, so the rows can be compared with each other.  A quiet
  session next to a busy one reads as flat.
- `scale: self` measures each row against its own largest sample, so
  every row fills its height and shows its shape.  Nothing can be read
  across rows: a session doing ten jobs a second looks like one doing
  ten thousand, and a session at a steady rate draws as a solid bar
  because every sample is its own maximum.

The footer indicates which choice is in effect.

## Detail view

`d` gives the selected session's job rate the whole screen:
`s` switches between two ways of scaling the sparklines.  Both scales start
at zero.  They differ in what a full height bar means:

- `scale: all` measures every row against the busiest sample on screen, so
  you can compare rows with each other.  A quiet session next to a busy one
  looks flat.
- `scale: self` measures each row against its own largest sample so every
  row fills its height and shows its shape.  You can't compare rows in this
  mode: a session doing ten jobs a second looks the same as one doing ten
  thousand.  A session running at a steady rate draws as a solid bar, because
  every sample is its own maximum.

The footer shows which scale is in use.

## Detail view

`d` shows the selected session's job rate on the whole screen:

```
   PID  SESSION DS0 DS1 DS2    NEXTJOB DELTA EXTL RECD RECN
  2100 aaaa1111 ACT ACT ACT      30223   710    0    0    0
┌ Job rate - PID 2100 - Session aaaa1111 ──────────────────────────────┐
│997   ⢀⠤⠒⠉⠉⠑⠢⢄                        ⢠⠒⠉⠉⠉⠑⠢⡀                        │
│747 ⢀⠔⠁       ⠱⡀                    ⢀⠔⠁      ⠈⢢                       │
│   ⠠⠊          ⠈⢆                  ⡔⠁          ⠑⡄                 ⢀⠎  │
│498             ⠈⠢⡀              ⢀⠜             ⠘⢄               ⢠⠊   │
│                  ⠑⢄            ⢀⠎                ⠣⡀            ⡰⠁    │
│249                ⠈⢆          ⡰⠁                  ⠘⢄         ⢀⠜      │
│                     ⠣⣀      ⢀⠎                      ⠣⡀      ⡠⠃       │
│0                      ⠉⠢⢄⡠⠤⠒⠁                        ⠈⠑⠤⣀⡠⠔⠊         │
└ Samples: 39 | Min: 0 | Max: 997 | Avg: 505 | Current: 710 ───────────┘
['d'/Esc: Back | 'q': Quit]
```

This graph is scaled to this session's own range, since there is only
one session on screen to compare.  The `s` setting still applies to
the table you come back to.

## Replaying captured output

`--dtrace-cmd` replaces the command ctop runs.  This can aid in testing
without a live system, or when replaying specific situations:
=======
This graph is always scaled to the session's own range, since there is only
one session on screen.  The `s` setting still applies when you go back to the
table.

## Replaying captured output

`--dtrace-cmd` replaces the command ctop runs.  This is useful for testing
without a live system, or for replaying a specific situation:

```
pfexec dtrace -s tools/dtrace/upstairs_raw.d > /tmp/capture.json
ctop --dtrace-cmd "cat /tmp/capture.json"
```

The records are read as fast as the file can be, rather than at the
rate they were produced, so the sparklines fill immediately.  ctop
stays up after the command finishes so the final state can be read

You can also use this to have ctop read in the output from a different
dtrace script, but note that it expects a specific output.

ctop reads the records as fast as it can read the file, not at the rate they
were produced, so the sparklines fill right away.  ctop keeps running after
the command finishes, so you can read the final state.

You can also point `--dtrace-cmd` at a different dtrace script, but its output
must be in the same format that `upstairs_raw.d` produces.
