# Rust library for CI/CD workflows

<!-- cspell:ignore dpkg -->

## Make release

- clone me:

  ```bash
  git clone --recursive git@github.com:megalomania428/rust-lib-ci.git go-lib-ci
  ```

- make tag and send to release:

  ```bash
  git checkout master && git pull
  git tag -fm $(git branch --sho) v1.0.0 && git push --force origin $(git describe)
  ```
