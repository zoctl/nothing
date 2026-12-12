# What .gitignore keeps out of Git: builds and scratch copies, not
# sources.
ignore = ["bin", "build", "dist"]

# The Go that everything builds and tests with, from go.dev.
toolchain "go" {
  version = "1.26.12"
  sha256 = {
    darwin_amd64 = "2fe7122cfcb50fd1e41e804402900c9ff142bd00aa9e4ffaa0de4f0340b0b5e6"
    darwin_arm64 = "8b4ad658d0e26c675a8ea1577dd19720e0abaa71d1b74745fb780e271889674d"
    linux_amd64  = "625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f"
    linux_arm64  = "f9d17b1a3568a74cf5ff519f43de64dd6b90460fb0fc875324b3df8aba991428"
  }
}
