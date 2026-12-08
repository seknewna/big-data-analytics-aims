import re

def mapper(line):
    """Emit (word, 1) for every word in the line."""
    for word in re.findall(r"[a-zà-ÿ']+", line.lower()):
        yield word, 1

def reducer(word, counts):
    """Add up the 1s for one word."""
    return sum(counts)
