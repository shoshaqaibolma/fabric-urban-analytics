"""Optional Python hooks referenced from source YAML (``pre_transform`` / ``post_transform``).

A hook has the signature ``hook(df, ctx, source) -> df`` and is used only when a rule is easier
to express (and unit-test) in code than declaratively.
"""
