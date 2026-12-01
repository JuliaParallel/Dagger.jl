# Lessons

- A reusable Datadeps plan belongs to the scheduler object that selected it.
  Matching graph structure and current processor membership alone can bypass an
  explicitly selected different scheduler. Keep scheduler identity in cache records;
  identity does not detect later mutation of the same scheduler object.
