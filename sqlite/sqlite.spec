# SQLite semantics specification
#
# This file specifies what SQLite queries mean. Each property gives a query
# and its meaning as an expression in relational algebra: for each value of
# the parameters, the query returns the rows of the expression.
#
# testing/spectest checks the SQLite frontend against this specification.

# WHERE keeps the rows for which the predicate is true. It drops the rows for
# which the predicate is false or NULL.
prop where(t: relation, p: predicate(t)) {
    SELECT * FROM t WHERE p
    ==
    t | where p
}

# JOIN keeps each pair of rows for which the predicate is true.
prop join(a, b: relation, p: predicate(a, b)) {
    SELECT * FROM a JOIN b ON p
    ==
    a * b | where p
}

# LEFT JOIN is the join, plus each row of the left side that has no match.
# Such a row has NULL in the columns of the right side.
prop left-join(a, b: relation, p: predicate(a, b)) {
    SELECT * FROM a LEFT JOIN b ON p
    ==
    (a * b | where p) + (a | antijoin b on p) * nulls(b)
}

# RIGHT JOIN is the join, plus each row of the right side that has no match.
# Such a row has NULL in the columns of the left side.
prop right-join(a, b: relation, p: predicate(a, b)) {
    SELECT * FROM a RIGHT JOIN b ON p
    ==
    (a * b | where p) + nulls(a) * (b | antijoin a on p)
}

# FULL JOIN is the join, plus each row of the two sides that has no match.
prop full-join(a, b: relation, p: predicate(a, b)) {
    SELECT * FROM a FULL JOIN b ON p
    ==
    (a * b | where p) + (a | antijoin b on p) * nulls(b) + nulls(a) * (b | antijoin a on p)
}

# A join reads the rows of the joins before it. For a row of the RIGHT JOIN
# that has no match, the predicate of the LEFT JOIN reads NULL in the columns
# of the left side.
prop right-join-then-left-join(a, b, c: relation, p: predicate(a, b), q: predicate(a, b, c)) {
    SELECT * FROM a RIGHT JOIN b ON p LEFT JOIN c ON q
    ==
    let ab = (a * b | where p) + nulls(a) * (b | antijoin a on p)
    (ab * c | where q) + (ab | antijoin c on q) * nulls(c)
}
