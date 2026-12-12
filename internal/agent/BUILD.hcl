# TestDeployConfig reads the config the agent is deployed with.
go_test "agent_test" {
  srcs = ["//deploy:agent.yaml"]
}
