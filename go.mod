module enty

go 1.24

require (
	github.com/trevorak/sq v0.1.0
	github.com/mattn/go-sqlite3 v1.14.17 // indirect, for tests
)

replace github.com/trevorak/sq v0.1.0 => ../sq/