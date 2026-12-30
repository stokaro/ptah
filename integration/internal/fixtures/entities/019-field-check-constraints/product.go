package entities

import "time"

// The status CHECK allows draft. Fixture 020 tightens the same named CHECK.
//
//ptah:schema:table name="products"
//ptah:schema:index table="products" name="idx_products_name" columns="name"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string

	// `price > 0` exists in 000-initial without a CHECK; adding it here
	// should yield an ALTER TABLE ADD CONSTRAINT under the Postgres
	// auto-name `products_price_check`.
	//ptah:schema:field name="price" type="DECIMAL(10,2)" not_null="true" check="price > 0"
	Price float64

	// New column with a CHECK inlined into ALTER TABLE ADD COLUMN.
	//ptah:schema:field name="stock" type="INTEGER" not_null="true" default_expr="0" check="stock >= 0"
	Stock int

	//ptah:schema:field name="status" type="VARCHAR(32)" not_null="true" default="active" check="status IN ('active','draft','archived')" check_name="products_status_valid"
	Status string

	//ptah:schema:field name="created_at" type="TIMESTAMP" not_null="true" default_expr="CURRENT_TIMESTAMP"
	CreatedAt time.Time

	//ptah:schema:field name="updated_at" type="TIMESTAMP" not_null="true" default_expr="CURRENT_TIMESTAMP"
	UpdatedAt time.Time
}
