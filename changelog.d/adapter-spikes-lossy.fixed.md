- **Football:** the Fox and Yahoo CFB adapters' spikes ("X spikes the ball.", "X spiked the ball") now set
  `qb_spike`, as do Fox NFL's (passer named); a Fox spike is an incompletion, not a completion. (#1583)
- **Football:** `KNOWN_LOSSY` lists what the Shield adapter really loses (air yards, YAC, CP, the wallclock and the
  ids), and Fox CFB / NFL declare `shotgun` and `no_huddle`, which their text never writes. (#1583)
