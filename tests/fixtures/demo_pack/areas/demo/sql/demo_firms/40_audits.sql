-- A firm has a revenue of zero or more, and a country of two letters.
SELECT * FROM gold WHERE revenue < 0;
SELECT * FROM gold WHERE length(country) <> 2;
