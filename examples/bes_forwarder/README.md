# Build Event Service through event forwarding

`check.py` runs buck2 with `buck2-bes-forwarder` (`app/buck2_bes`) as the daemon's event
forwarding helper, against `fake_bes_server.py`, and checks that the helper gets each
triggered command's header, events and result, and that the server receives a complete
invocation for each: a build that succeeds, one that fails and a test run. The helper's settings
come from the `[bes]` section the check adds to this project's `.buckconfig` and from the
command's `-c`, with no `BUCK2_BES_*` variable set.
`-c bes.backend= -c bes.connection=` turns the stream off with a line in the helper's log, and a command whose client does not set the trigger starts no helper and prints no link.

The helper writes the streams' files to `fake_cas_server.py`, a store that takes writes over TLS only, with a certificate authority of its own, which the check names in the `[buck2_re_client]` section it adds, with an `http_headers` entry the store must see on each write.
`[bes] connection = re_client` gives the stream, and so the uploads, those headers; the section also has an `engine_address`, without which the stream borrows nothing from it.
The client prints the link to each published command's results, from `[bes] results_url`, as the command starts and ends.

```sh
python3 examples/bes_forwarder/check.py --buck2 <buck2> --helper <buck2-bes-forwarder>
```

It needs a Python with `grpcio`, `grpcio-tools` and `cryptography`. The project,
`fake_bes_server.py` and `bes_check.py` are copies of `examples/bes`'s, from the
in-daemon sink's check, so this check runs without that sink. It writes `.bucksettings.toml`
and the `bes-forwarder` link here, and removes them, and the sections it adds to `.buckconfig`,
when the checks pass.
