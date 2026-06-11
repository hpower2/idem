# Contributing to idem

Thanks for your interest in improving `idem`!

## Where to start

- Read the [ROADMAP.md](ROADMAP.md) to see where the project is headed and which
  work is planned.
- Browse issues labeled
  [`good first issue`](https://github.com/hpower2/idem/labels/good%20first%20issue)
  for scoped, friendly entry points.

## Development

```sh
gofmt -l .        # must print nothing
go vet ./...
go test -race ./...
```

All three must pass before you open a pull request. CI runs them on Go 1.22 and 1.23.

## Pull requests

- Keep changes focused and covered by tests.
- Follow the existing code style and conventions.
- Reference the issue your PR addresses.

By contributing, you agree that your contributions are licensed under the
project's [LICENSE](LICENSE).
