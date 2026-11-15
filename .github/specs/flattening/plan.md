# Flattening

## Input and output

The flattening service receives a list of JSON objects produced by preprocessing. The
input may come from multiple JSON files or one large JSON document; that distinction
ends before this service.

The output uses a hybrid model:

- The main table contains scalar fields and nested object fields.
- Each list becomes a related child table.
- Child tables keep references to their parent rows.
- Independent lists are not combined in the main table and therefore do not create a
  Cartesian product.
- Nested lists keep the relationship with the specific parent list item.
- Every generated row has a stable technical identifier when the source does not
  provide one.

### Example input

```json
[
{
  "customer_id": "c-001",
  "profile": {
    "name": "Ana",
    "address": {
      "city": "Rio de Janeiro",
      "country": "Brazil"
    }
  },
  "orders": [
    {
      "order_id": "o-100",
      "status": "paid",
      "items": [
        {
          "sku": "book-1",
          "quantity": 2,
          "attributes": {
            "color": "blue",
            "tags": ["education", "paper"]
          }
        },
        {
          "sku": "pen-2",
          "quantity": 5,
          "attributes": {
            "color": "black",
            "tags": ["paper"]
          }
        }
      ]
    },
    {
      "order_id": "o-101",
      "status": "pending",
      "items": [
        {
          "sku": "notebook-3",
          "quantity": 1,
          "attributes": {
            "color": "green",
            "tags": ["paper"]
          }
        }
      ]
    }
  ],
  "channels": ["email", "sms"],
  "metadata": {
    "newsletter": true,
    "language": null
  }
},
{
  "customer_id": "c-002",
  "profile": {
    "name": "Bruno",
    "address": {
      "city": "Niteroi",
      "country": "Brazil"
    }
  },
  "orders": [
    {
      "order_id": "o-200",
      "status": "paid",
      "items": [
        {
          "sku": "book-1",
          "quantity": 1,
          "attributes": {
            "color": "blue",
            "tags": ["education"]
          }
        }
      ]
    }
  ],
  "channels": ["email"],
  "metadata": {
    "newsletter": false,
    "language": "pt-BR"
  }
}
]
```

### Example output

#### Customers

| customer_row_id | customer_id | profile.name | profile.address.city | profile.address.country | metadata.newsletter | metadata.language |
|---|---|---|---|---|---|---|
| cr-001 | c-001 | Ana | Rio de Janeiro | Brazil | true | null |
| cr-002 | c-002 | Bruno | Niteroi | Brazil | false | pt-BR |

#### Orders

| order_row_id | customer_row_id | order_id | status |
|---|---|---|---|
| or-001 | cr-001 | o-100 | paid |
| or-002 | cr-001 | o-101 | pending |
| or-003 | cr-002 | o-200 | paid |

#### Order items

| item_row_id | order_row_id | sku | quantity | attributes.color |
|---|---|---|---|---|
| it-001 | or-001 | book-1 | 2 | blue |
| it-002 | or-001 | pen-2 | 5 | black |
| it-003 | or-002 | notebook-3 | 1 | green |
| it-004 | or-003 | book-1 | 1 | blue |

#### Item tags

| item_row_id | tag |
|---|---|
| it-001 | education |
| it-001 | paper |
| it-002 | paper |
| it-003 | paper |
| it-004 | education |

#### Customer channels

| customer_row_id | channel |
|---|---|
| cr-001 | email |
| cr-001 | sms |
| cr-002 | email |

This output preserves the hierarchy and avoids multiplying the two independent lists
`orders` and `channels`. The `items` list remains associated with its order, and the
`tags` list remains associated with its item. Each table can be stored and profiled
independently in Delta Lake, while the identifiers allow related analysis through
joins.
