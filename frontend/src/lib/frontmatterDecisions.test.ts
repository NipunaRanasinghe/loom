import { describe, expect, it } from "vitest";
import { frontmatterFields, frontmatterNamesDecisions, isMarkdownFile } from "./frontmatterDecisions";

describe("frontmatterNamesDecisions", () => {
  it("finds a decisions: key at column 0 of a closed frontmatter", () => {
    expect(frontmatterNamesDecisions("---\ndecisions:\n- x\n---\n# Spec")).toBe(true);
    expect(frontmatterNamesDecisions("\uFEFF---\r\ndecisions:\r\n  - x\r\n---\r\n")).toBe(true);
    expect(frontmatterNamesDecisions("---\ntitle: Spec\ndecisions: [x]\n---")).toBe(true);
  });

  it("finds none indented under another key, unclosed in the head, or after the frontmatter", () => {
    expect(frontmatterNamesDecisions("---\nmeta:\n  decisions:\n    - x\n---\n")).toBe(false);
    expect(frontmatterNamesDecisions("---\ndecisions:\n- x\n")).toBe(false);
    expect(frontmatterNamesDecisions("---\ntitle: Spec\n---\ndecisions:\n- x\n")).toBe(false);
    expect(frontmatterNamesDecisions("# Spec\ndecisions:\n")).toBe(false);
  });

  it("reads only the delimiters the server reads: no `...` line, no trailing space", () => {
    expect(frontmatterNamesDecisions("---\ndecisions:\n  - decision:3f9a0c2e7b1d4a55\n...\n# Spec")).toBe(false);
    expect(frontmatterNamesDecisions("--- \ndecisions:\n- x\n---\n")).toBe(false);
    expect(frontmatterNamesDecisions("---\ndecisions:\n- x\n--- \n")).toBe(false);
  });
});

describe("frontmatterFields", () => {
  it("reads a one-line title and tags written inline, as a list or comma-separated", () => {
    expect(frontmatterFields('---\ntitle: "Team Handbook"\ntags: [onboarding, "people"]\n---\n# Hi')).toEqual({
      title: "Team Handbook",
      tags: ["onboarding", "people"],
    });
    expect(frontmatterFields("\uFEFF---\r\ntitle: Notes\r\ntags:\r\n  - a\r\n  - 'b'\r\nowner: x\r\n---\r\n")).toEqual({
      title: "Notes",
      tags: ["a", "b"],
    });
    expect(frontmatterFields("---\ntags: a, b,\n---\n").tags).toEqual(["a", "b"]);
    expect(frontmatterFields('---\ntags: "onboarding, people"\n---\n').tags).toEqual(["onboarding", "people"]);
    // A list at column 0, as a YAML dump writes it, ends at the next key.
    expect(frontmatterFields("---\ntags:\n- a\n- b\ntitle: T\n---\n")).toEqual({ title: "T", tags: ["a", "b"] });
  });

  it("finds nothing without a closed frontmatter, or keys indented under another", () => {
    expect(frontmatterFields("# Title\ntitle: x")).toEqual({ title: "", tags: [] });
    expect(frontmatterFields("---\ntitle: x\n")).toEqual({ title: "", tags: [] });
    expect(frontmatterFields("---\nmeta:\n  title: x\n---\n")).toEqual({ title: "", tags: [] });
  });
});

describe("isMarkdownFile", () => {
  it("reads the extractor's Markdown names and type", () => {
    expect(isMarkdownFile({ name: "spec.md", type: "" })).toBe(true);
    expect(isMarkdownFile({ name: "SPEC.MDX", type: "" })).toBe(true);
    expect(isMarkdownFile({ name: "spec", type: "text/markdown" })).toBe(true);
    expect(isMarkdownFile({ name: "notes.txt", type: "text/plain" })).toBe(false);
  });
});
