# Contributing to kafka-odin

kafka-odin is an open source project. We welcome contributions to kafka-odin of any kind including
documentation, organization, tutorials, bug reports, issues, feature requests, feature implementations,
pull requests, etc.

## Table of Contents

* [Reporting Issues](#reporting-issues)
* [Submitting Patches](#submitting-patches)
  * [Code Contribution](#code-contribution)
  * [Git Commit Message Guidelines](#git-commit-message-guidelines)
  * [Fetching the Source From GitHub](#fetching-the-source-from-github)
  * [Building kafka-odin with Your Changes](#building-kafka-odin-with-your-changes)

## Reporting Issues

If you believe you have found a defect in kafka-odin, use the GitHub issue tracker to report the problem
to the maintainers.
When reporting the issue, please provide the version of kafka-odin, what version(s) of Kafka and Odin
you are testing against, and your operating system.

## Submitting Patches

kafka-odin welcomes all contributors and contributions regardless of skill or experience levels. If you
are interested in helping with the project, we will help you with your contribution.

### Code Contribution

To make contributions as seamless as possible, we ask the following:

* Go ahead and fork the project and make your changes. We encourage pull requests to allow for review and discussion of code changes.
* When you're ready to create a pull request, be sure to:
    * Have test cases for the new code. If you have questions about how to do this, please ask in your pull request.
    * Run `odin check -vet -strict-style ./...` and resolve any warnings.
    * Squash your commits into a single commit. `git rebase -i`. It's okay to force update your pull request with `git push -f`.
    * Follow the **Git Commit Message Guidelines** below.

### Git Commit Message Guidelines

This [blog article](http://chris.beams.io/posts/git-commit/) is a good resource for learning how to write
good commit messages, the most important part being that each commit message should have a title/subject
in imperative mood starting with a capital letter and no trailing period:
*"Return error on wrong use of the Reader"*, **NOT** *"returning some error."*

Also, if your commit references one or more GitHub issues, always end your commit message body with
*See #1234* or *Fixes #1234*. Replace *1234* with the GitHub issue ID. The last example will close the
issue when the commit is merged into *main*.

Please use a short and descriptive branch name, e.g. NOT "patch-1". It's very common but creates a naming
conflict each time when a submission is pulled for a review.

An example:

```text
Add Code of Conduct and Code Contribution Guidelines

Add a full Code of Conduct and Code Contribution Guidelines document.
Provide description on how best to retrieve code, fork, checkout, and commit changes.

Fixes #1
```

### Fetching the Source From GitHub

```bash
mkdir $HOME/src
cd $HOME/src
git clone https://github.com/denisbytes/kafka-odin.git
cd kafka-odin
odin check ./...
```

To make changes to kafka-odin's source:

1. Create a new branch for your changes (the branch name is arbitrary):

    ```bash
    git checkout -b branch1234
    ```

1. After making your changes, commit them to your new branch:

    ```bash
    git commit -a -v
    ```

1. Fork kafka-odin in GitHub.

1. Add your fork as a new remote (the remote name, "upstream" in this example, is arbitrary):

    ```bash
    git remote add upstream git@github.com:USERNAME/kafka-odin.git
    ```

1. Push your branch (the remote name, "upstream" in this example, is arbitrary):

    ```bash
    git push upstream
    ```

1. You are now ready to submit a PR based upon the new branch in your forked repository.

### Building kafka-odin with Your Changes

```bash
odin check -vet -strict-style ./...
make test
```
