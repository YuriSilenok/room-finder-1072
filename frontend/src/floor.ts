// EIOS has no floor field. Infer only conventional three-digit room numbers.
// Examples: Б-307 -> 3; Гл-240(1) -> 2. Б1-43 and named halls remain unknown.
export function inferFloor(name:string):number|null {
  const match=name.trim().match(/^[^-]+-\s*([1-9])\d{2}(?:[А-Яа-яЁёA-Za-z])?(?:\([^)]*\))?$/);
  return match?Number(match[1]):null;
}
