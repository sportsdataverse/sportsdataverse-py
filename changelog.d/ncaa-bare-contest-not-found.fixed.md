- **NCAA:** a deleted contest's bare `Contest not found` body is `NoDataError` after one request, not an unsolved
  challenge that swept the proxy pool; `refresh_officials` skips a failing contest (new `failed` count) and halts
  only on a second failure in a row (#1506)
