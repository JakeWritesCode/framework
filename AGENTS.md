# Repository guidance

- Always model closed sets of values as enums. Use a PostgreSQL `CREATE TYPE ... AS ENUM`
  in migrations and typed constants in Go instead of a text column plus a `CHECK` constraint.
