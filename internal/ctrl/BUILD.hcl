# TestWorkflowOnV010Snapshot reads the store's v0.1.0 snapshot.
go_test "ctrl_test" {
  srcs = ["//internal/store/testdata:v0.1.0.json"]
}
