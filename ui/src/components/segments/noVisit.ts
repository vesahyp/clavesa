/**
 * What "no visit" means for the accounts of a people segment that have no
 * event in the range (ADR-041, ADR-042 amended 2026-12-18). The data
 * knows a signed-in account only from its first sign-in (an auth event)
 * on. When that day is inside the range, an account with no visit was
 * not seen signed in since that day; it may have come before it,
 * anonymously. With no sign-in at all in the data, nothing is known.
 */

const count = (n: number) => n.toLocaleString("en-US");

/**
 * The words after "N accounts": "not seen signed in since 2026-12-13,
 * when sign-in tracking began". signInStart is the answer's
 * sign_in_start, rangeStart its range.start.
 */
export function noVisitMeaning(signInStart: string | undefined, rangeStart: string | undefined): string {
  if (!signInStart) return "not seen signed in: the data has no sign-in yet";
  if (rangeStart && signInStart > rangeStart) return `not seen signed in since ${signInStart}, when sign-in tracking began`;
  return "with no visit in this range";
}

/** "75 matching accounts not seen signed in since 2026-12-13, when sign-in tracking began". */
export function noVisitText(n: number, signInStart: string | undefined, rangeStart: string | undefined, matching: boolean): string {
  return `${count(n)} ${matching ? "matching " : ""}${n === 1 ? "account" : "accounts"} ${noVisitMeaning(signInStart, rangeStart)}`;
}

/**
 * The member list's count line for the accounts it does not list:
 * "75 more match but have not signed in since 2026-12-13, when sign-in
 * tracking began". more: the list shows members with a visit above it.
 */
export function noVisitCountText(n: number, more: boolean, signInStart: string | undefined, rangeStart: string | undefined): string {
  const who = `${count(n)} ${more ? "more" : n === 1 ? "account" : "accounts"}`;
  const does = n === 1 ? "matches" : "match";
  if (!signInStart) return `${who} ${does}, but the data has no sign-in yet`;
  const has = n === 1 ? "has" : "have";
  if (rangeStart && signInStart > rangeStart) return `${who} ${does} but ${has} not signed in since ${signInStart}, when sign-in tracking began`;
  return `${who} ${does} but ${has} no visit in this range`;
}
