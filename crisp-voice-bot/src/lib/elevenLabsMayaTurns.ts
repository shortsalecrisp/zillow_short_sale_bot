// Transcript evidence for the listing-first script. Each question is a
// separate decision. A positive answer at one stage never implies the next.
export const MAYA_LISTING_CHECK = /^(?:[^?]*[.!]\s+)?are you the listing agent for (?!the short sale at\b)(?![^?]*\b(?:or|and (?:can|do|would|are|will))\b)[^?]{1,140}\?\s*$/i;
export const MAYA_SERVICE_REASON = /\b(?:he handles the lender calls and paperwork at no cost to you or the seller|would help with the lender calls or paperwork be useful on this one)\b/i;
export const MAYA_SERVICE_CHECK = /^(?:[^?]*[.!]\s+)?(?:would that help on this one|would help with the lender calls or paperwork be useful on this one)\?\s*$/i;
export const MAYA_JOIN_CHECK = /^(?:[^?]*[.!]\s+)?would you like me to see if yoni can join us now\?\s*$|^yoni can help find out why the bank keeps asking for the same paperwork[.!]\s+would you like me to see if he can join us now\?\s*$/i;
