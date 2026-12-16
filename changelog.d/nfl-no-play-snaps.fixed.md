- **NFL:** a play a penalty wiped out ("No Play") is no longer a carry, attempt, sack or play in the boxes. ESPN types
  it "Penalty" only some of the time (46% in 2021-2024). Its penalty and EPA still count. nflfastR keeps these runs and
  passes in its `pass` and `rush` flags, so EPA per play over those flags differs from ours. (#1677)
- **NFL:** a run or catch whose touchdown alone was "NULLIFIED by Penalty" counts again, up to the foul. (#1677)
