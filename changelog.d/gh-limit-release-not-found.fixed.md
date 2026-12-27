- **Release uploads:** a used-up GitHub request limit or a server error no longer reads as "release not found", which
  made uploads give up at once and the Lahman, Retrosheet, World Cup and Transfermarkt builders try to create a release
  that exists. Only GitHub's own 404 now means the release is missing. (#2032)
