# What .gitignore keeps out of Git: builds and scratch copies, not
# sources.
ignore = ["bin", "build", "dist"]

required_version = "~> 0.5"

# The Go that everything builds and tests with, from go.dev; its sums
# are in everything.hcl.lock.
toolchain "go" {
  version = "1.26.12"
}
