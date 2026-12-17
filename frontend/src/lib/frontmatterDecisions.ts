/** What the Library's add dialog reads of a Markdown frontmatter: whether a picked file names
 *  decisions (an upload stores frontmatter as text and links no decision, so the dialog says
 *  so), and the title and tags of pasted text, which fill the form's fields. */

/** The bytes of a file's start the check reads: the server's frontmatter bound (8,192
 *  bytes, docs/features/knowledge.md) and its two delimiter lines. */
export const FRONTMATTER_HEAD_BYTES = 8_448;

const MARKDOWN_NAME = /\.(md|markdown|mdx)$/i;
const DECISIONS_KEY = /^decisions\s*:/;
// A delimiter line as the server's `section_split.frontmatter_block` reads one: `---` and
// nothing after it but `\r`.
const DELIMITER = /^---\r*$/;
const SCALAR_KEY = (key: string) => new RegExp(`^${key}\\s*:\\s*(.*?)\\s*$`);
const LIST_ITEM = /^\s*-\s+(.*?)\s*$/;

/** A file the extractor reads as Markdown, as `server/core/document_formats.py` names
 *  it: `.md`, `.markdown` or `.mdx`, or the type `text/markdown`. */
export function isMarkdownFile(file: Pick<File, "name" | "type">): boolean {
  return MARKDOWN_NAME.test(file.name) || file.type === "text/markdown";
}

/** The lines of the frontmatter `head` opens with (leading BOMs skipped, a `---` line,
 *  closed by a later `---` line inside `head`), each without its `\r`; null for none. */
function frontmatterLines(head: string): string[] | null {
  const [first, ...lines] = head.replace(/^\uFEFF+/, "").split("\n");
  if (!DELIMITER.test(first)) return null;
  const end = lines.findIndex((line) => DELIMITER.test(line));
  return end < 0 ? null : lines.slice(0, end).map((line) => line.replace(/\r+$/, ""));
}

/** Whether `head`, a file's first bytes decoded, opens with a frontmatter that holds a
 *  `decisions:` key at column 0. A line test, not a YAML parse: it decides only whether
 *  the dialog shows its line. */
export function frontmatterNamesDecisions(head: string): boolean {
  return !!frontmatterLines(head)?.some((line) => DECISIONS_KEY.test(line));
}

/** A YAML scalar as written on one line: its quotes taken off. */
function unquoted(value: string): string {
  const quoted = /^(["'])(.*)\1$/.exec(value.trim());
  return (quoted ? quoted[2] : value).trim();
}

/** The `title` and `tags` of the frontmatter `text` opens with, as the form's fields take
 *  them: a one-line title, and tags written `[a, b]`, `a, b` or as a list of `- a` lines.
 *  A line test, not a YAML parse; "" and [] for what it does not find. */
export function frontmatterFields(text: string): { title: string; tags: string[] } {
  const lines = frontmatterLines(text) ?? [];
  const value = (key: string) => {
    for (const line of lines) {
      const m = SCALAR_KEY(key).exec(line);
      if (m) return m[1];
    }
    return null;
  };
  const title = unquoted(value("title") ?? "");
  const tagsValue = value("tags");
  let tags: string[] = [];
  if (tagsValue) {
    // Unquoted first: a quoted `"a, b"` is one scalar of two tags.
    tags = unquoted(tagsValue)
      .replace(/^\[(.*)\]$/, "$1")
      .split(",")
      .map(unquoted);
  } else if (tagsValue === "") {
    const at = lines.findIndex((line) => SCALAR_KEY("tags").test(line));
    for (const line of lines.slice(at + 1)) {
      const item = LIST_ITEM.exec(line);
      if (!item) break;
      tags.push(unquoted(item[1]));
    }
  }
  return { title, tags: tags.filter(Boolean) };
}
