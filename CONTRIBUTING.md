# Contributing to potok

Thank you for taking a look. potok is still being designed and built, so ideas, questions and real
examples are as useful as code.

## Share an idea or a problem

Open an [issue](https://github.com/todorkolev/potok/issues) if:

- you have a pipeline that is hard to write today
- an operator you rely on is missing from the [specification](docs/spec.md)
- something is unclear, or would not work for your case

A short example of your inputs and the output you expect helps more than a long description.

## Change something

- For a typo or a clearer sentence, open a pull request directly.
- For a change in behavior, open an issue first, so we can agree on it before you spend time.
- Keep each pull request to one change. If it changes behavior, update the specification in the same
  pull request.

## Adding an operator

A new operator should do one thing and work well with the others. It needs:

- a short description and an example that runs
- tests for the [acceptance checks](docs/spec.md#9-acceptance-checks) that apply to it
- a limit on everything it keeps in memory
- the time from the records, if it depends on time

By contributing, you agree that your work is available under the [MIT license](LICENSE).
