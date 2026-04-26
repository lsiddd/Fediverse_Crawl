from fedicrawler import __main__ as cli
from fedicrawler import seeds


def test_seed_file_command_reads_stdin(monkeypatch, capsys):
    queued = []

    monkeypatch.setattr(cli.sys, "stdin", ["example.test\n", "https://other.test/path\n"])
    monkeypatch.setattr(seeds, "queue_seed_hosts", lambda hosts: queued.extend(hosts) or list(hosts))

    assert cli.main(["seed-file", "-"]) == 0

    assert queued == ["example.test", "other.test"]
    assert capsys.readouterr().out == "queued 2 seed hosts\n"
