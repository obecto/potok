# Contributing to potok

Thank you for taking a look. potok is at the design stage, so comments on the
[specification](docs/spec.md) are the most useful contribution right now.

## Discuss the design

Open an [issue](https://github.com/todorkolev/potok/issues) if:

- something in the specification is unclear, or would not work for your case
- you see a problem with one of the [design decisions](docs/spec.md#10-design-decisions)
- an operator you rely on is missing

A short example of your inputs and the output you expect helps more than a long description.

## Change something

- For a typo or a clearer sentence, open a pull request directly.
- For a change in behavior, open an issue first, so we can agree on it before you spend time.
- Keep each pull request to one change. If it changes behavior, update the specification in the same
  pull request.

## Rules that every operator follows

1. No buffer without a limit.
2. No record dropped because of load.
3. Time comes from the data or from the program, never from the computer's clock.
4. It passes all the checks in [section 9](docs/spec.md#9-acceptance-checks) that apply to it.

By contributing, you agree that your work is available under the [MIT license](LICENSE).
