module github.com/CL0UD6LOCK/kiln-agent

go 1.24.0

replace github.com/CL0UD6LOCK/kiln => ../kiln

require (
	github.com/CL0UD6LOCK/kiln v0.0.0-20261204152348-3f6f81f222e1
	github.com/go-sql-driver/mysql v1.10.1
)

require filippo.io/edwards25519 v1.2.0 // indirect
