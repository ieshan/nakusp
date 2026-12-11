module github.com/ieshan/nakusp/transports/postgres

go 1.27

replace github.com/ieshan/nakusp => ../../

require (
	github.com/ieshan/idx v1.3.3
	github.com/ieshan/nakusp v0.0.0
	github.com/ieshan/timi v1.1.8
	gorm.io/driver/postgres v1.6.3
	gorm.io/gorm v1.31.3-0.20260914162115-b3d3bf219f02
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/pgx/v5 v5.13.0 // indirect
	github.com/jackc/puddle/v2 v2.2.4 // indirect
	github.com/jinzhu/inflection v1.0.0 // indirect
	github.com/jinzhu/now v1.1.5 // indirect
	github.com/mattn/go-sqlite3 v1.14.53 // indirect
	github.com/oklog/ulid/v2 v2.1.2 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)
