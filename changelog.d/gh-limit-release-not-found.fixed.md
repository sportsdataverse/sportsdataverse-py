- **Release uploads:** a used-up GitHub request limit or a server error no longer reads as "release not found". gh says
  that of a release that exists, so uploads gave up at once and the Lahman, Retrosheet, World Cup and Transfermarkt
  builders tried to create the release again. The tag is now looked up on its own, and only a 404 means it is missing.
