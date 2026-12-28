data "external_schema" "ent" {
  program = ["go", "run", "-mod=readonly", "."]
}

env "ent" {
  src = data.external_schema.ent.url
  dev = "sqlite://dev?mode=memory"
  url = "sqlite://app?mode=memory"
}
