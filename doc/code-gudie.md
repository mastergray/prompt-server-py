# Python coding guide

Use this guide for naming, file layout, and documentation in Python
projects. Adapt the package layout to the responsibilities the project
actually has.

## Project organization

- Give each major component a package, even if it starts with one
  implementation module. Name packages for what they own.
- Give a major class its own `snake_case` module. Keep closely related
  types and private helpers alongside it when they don't have an
  independent responsibility. Put the primary class above its private
  supporting classes.
- Use package `__init__.py` files for package documentation and
  intentional public exports. Put implementation in the modules that
  own it.
- Put related component settings in a typed options object when that
  makes the constructor easier to understand. Keep component-specific
  settings with the component rather than in a catch-all module.
- Keep application wiring at entry points, core behavior in the
  components that own it, and framework or external-system details
  behind adapters when those boundaries exist. Don't add a layer just
  to match a template.

| Typical location | What belongs there |
| --- | --- |
| `pyproject.toml` | Package metadata, dependency declarations, and tool configuration |
| `src/<package>/` | Importable code organized by responsibility |
| `tests/` | Tests named for a behavior or component, with shared fixtures kept separate |
| `docs/` | Design notes, usage guides, and contributor documentation |
| `examples/` | Runnable examples that use the public interface |

## Python style

### Imports and docstrings

Group standard-library, third-party, and project imports separately.
Comment imports by what they do **in this module**. Related imports can
share a comment when it explains their role. Explain why they are
needed, not what the imported name already says.

Add a short module docstring and give each class and method a
docstring that explains its responsibility. Use ordinary Python type
annotations. Document units, side effects, or ownership when they're
not clear from the signature.

### Class member order

Use the following section headings in this order. Omit empty sections.

1. Class Fields
2. Instance Fields
3. Constructor
4. Properties
5. Public Instance Methods
6. Private Instance Methods
7. Class Methods
8. Static Methods

Use an **Instance Fields** section for per-instance fields declared in
the class body, including dataclass fields. Keep shared fields, such as
`ClassVar` declarations, under **Class Fields**. Fields declared only by
assigning to `self` stay in the constructor. Do not repeat their
declarations just to fill a section.

Document each field directly above its declaration or assignment.
Related fields may share a comment if it explains each one. Describe
purpose, units, defaults, or what an absent value means when relevant.
Leave a blank line after the constructor docstring and between
documented groups.

For example, this class documents which clock its deadline uses so
readers know how to compare it.

```python
from time import monotonic  # Measure elapsed time independently of wall-clock changes.


class TimeBudget:
    """Track the time remaining for an operation."""

    ###############
    # Constructor #
    ###############

    def __init__(self, duration_seconds: float) -> None:
        """Start a budget that expires after the given number of seconds."""

        # Store the deadline in monotonic seconds for later comparisons:
        self._deadline = monotonic() + duration_seconds

    ##############
    # Properties #
    ##############

    @property
    def expired(self) -> bool:
        """Return whether the operation has used its time budget."""
        return monotonic() >= self._deadline
```

Apply these conventions to the code you're changing. Keep unrelated
formatting changes separate from behavior changes so each is easier to
review.
