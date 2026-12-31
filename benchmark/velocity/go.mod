module github.com/oarkflow/cqlite/benchmark/velocity

go 1.27.0

require (
	github.com/oarkflow/cqlite v0.0.0
	github.com/oarkflow/velocity v0.0.0
	github.com/oarkflow/velocity/v2 v2.0.0
)

require (
	github.com/fsnotify/fsnotify v1.10.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/oarkflow/bcl v0.0.37 // indirect
	github.com/oarkflow/config v0.0.1 // indirect
	github.com/oarkflow/convert v0.0.6 // indirect
	github.com/oarkflow/licensing v0.0.34 // indirect
	github.com/oarkflow/money v0.0.3 // indirect
	github.com/oarkflow/previewer v0.0.7 // indirect
	github.com/oarkflow/shamir v0.0.3 // indirect
	github.com/oarkflow/sqlparser v0.0.2 // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.3 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/term v0.47.0 // indirect
	golang.org/x/text v0.43.0 // indirect
)

replace (
	github.com/oarkflow/cqlite => ../../
	github.com/oarkflow/velocity => ../../../velocity
	github.com/oarkflow/velocity/v2 => ../../../velocity/v2
)
