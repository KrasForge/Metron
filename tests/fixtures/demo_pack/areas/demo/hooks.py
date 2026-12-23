def initials(a, b):
    """The share of first letters two names have in common."""
    x, y = ({word[0].lower() for word in name.split()} for name in (a, b))
    return len(x & y) / len(x | y)
