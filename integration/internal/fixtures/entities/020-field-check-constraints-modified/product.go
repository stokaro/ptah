package entities

import "time"

// The status CHECK keeps its name and rejects draft. The plan replaces its expression.
//
//ptah:schema:table name="products"
//ptah:schema:index table="products" name="idx_products_name" columns="name"
type Product struct {
	//ptah:schema:field name="id" type="SERIAL" primary="true"
	ID int64

	//ptah:schema:field name="name" type="VARCHAR(255)" not_null="true"
	Name string

	// price: was auto-named `products_price_check` in 019; now explicitly
	// named `products_price_positive`. The diff should produce one
	// ConstraintsRemoved (old auto-name) + one ConstraintsAdded (new name).
	//ptah:schema:field name="price" type="DECIMAL(10,2)" not_null="true" check="price > 0" check_name="products_price_positive"
	Price float64

	// stock: CHECK annotation dropped. Diff should produce one
	// ConstraintsRemoved targeting `products_stock_check`.
	//ptah:schema:field name="stock" type="INTEGER" not_null="true" default_expr="0"
	Stock int

	//ptah:schema:field name="status" type="VARCHAR(32)" not_null="true" default="active" check="status IN ('active','archived')" check_name="products_status_valid"
	Status string

	//ptah:schema:field name="created_at" type="TIMESTAMP" not_null="true" default_expr="CURRENT_TIMESTAMP"
	CreatedAt time.Time

	//ptah:schema:field name="updated_at" type="TIMESTAMP" not_null="true" default_expr="CURRENT_TIMESTAMP"
	UpdatedAt time.Time
}
