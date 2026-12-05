-- Checks that hold for any Firestorm database, whichever store owns it.
-- name: quick-check?
SELECT quick_check FROM pragma_quick_check;
