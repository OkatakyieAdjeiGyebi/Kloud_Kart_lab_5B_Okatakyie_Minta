# ER diagram: original Kloud Kart event feed

The source is a flat CSV feed with one row per shopper activity event. It does not include normalized customer, session, product, or category tables, nor does it declare foreign keys. The diagram below shows the logical entities suggested by the identifier columns; the three links are inferred and optional because their IDs can be blank. `category` remains an event attribute because the feed does not provide a category catalogue or a product-to-category table.

```mermaid
erDiagram
    CUSTOMER o|--o{ SHOPPER_EVENT : "customer_id (inferred)"
    SHOPPING_SESSION o|--o{ SHOPPER_EVENT : "session_id (inferred)"
    PRODUCT o|--o{ SHOPPER_EVENT : "product_id (inferred)"

    CUSTOMER {
        string customer_id PK "identifier observed on event rows; no customer attributes supplied"
    }

    SHOPPING_SESSION {
        string session_id PK "identifier observed on event rows; no session attributes supplied"
    }

    PRODUCT {
        int product_id PK "identifier observed on event rows; no product attributes supplied"
    }

    SHOPPER_EVENT {
        string event_id PK
        datetime event_time
        string session_id FK "nullable in source"
        string customer_id FK "nullable in source"
        int product_id FK "nullable in source"
        string category
        string event_type
        int quantity
        decimal unit_price
        string currency
        string device
        string city
    }
```

## Source fields

The original CSV header is `event_id, event_time, session_id, customer_id, product_id, category, event_type, quantity, unit_price, currency, device, city`. Keys marked `FK` above are identifiers repeated on event rows, not enforced database foreign keys. `event_id` is the only source field used as an event-level identity in the project. No order or transaction identifier is supplied.

The source may contain blank or malformed values, so inferred links are not guaranteed for every row. This diagram describes the original feed's logical shape, not the later PostgreSQL analytics schema.
