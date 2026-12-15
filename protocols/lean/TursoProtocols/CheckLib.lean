import TursoProtocols.Trusted.Dsl

/-! # The checks of the top theorems

`Check.lean` and `MvccCheck.lean` run these checks on their own trees:
- each constant in the namespace of the properties is a definition of type
  `Prop` (a closed property), apart from names that Lean generates;
- each property has a theorem whose type is exactly that property, and
- that theorem depends only on the axioms `propext`, `Classical.choice` and
  `Quot.sound`. This refuses `sorryAx` and the axioms of `Trusted/External.lean`;
- each Rust citation (`leaf`, `@[rust]`, `(rust := ...)`) names a file that
  exists in the repository, lines that are inside that file, and a symbol that
  those lines contain as a whole identifier. -/

namespace TursoProtocols.Check
open Lean Elab Command

/-- The axioms that a top theorem can use. -/
def allowedAxioms : List Name := [``propext, ``Classical.choice, ``Quot.sound]

/-- Fails unless each constant in the namespace `ns` is a closed `def : Prop`
with a theorem of that type that uses only `allowedAxioms`. -/
def checkProps (ns : Name) : CommandElabM Unit := do
  let env ← getEnv
  let consts := env.constants.fold (init := #[]) fun acc n ci =>
    if ns.isPrefixOf n then acc.push (n, ci) else acc
  let mut props := #[]
  for (n, ci) in consts do
    match ci with
    | .defnInfo d =>
      if d.type == .sort .zero then props := props.push n
      else throwError "Check: {n} in {ns} is not a closed `def : Prop`"
    | _ =>
      -- Lean generates internal names and equation theorems for definitions.
      unless n.isInternalDetail || (← liftCoreM (Meta.isEqnThm n)) do
        throwError "Check: {n} in {ns} is not a closed `def : Prop`"
  if props.isEmpty then
    throwError "Check: the namespace {ns} has no Prop definitions"
  for p in props do
    let proof := env.constants.fold (init := none) fun acc n ci =>
      match acc, ci with
      | none, .thmInfo t => if t.type == .const p [] then some n else none
      | acc, _ => acc
    let some thm := proof
      | throwError "Check: the property {p} has no theorem of type {p}"
    let bad := (← collectAxioms thm).filter (fun a => !allowedAxioms.contains a)
    unless bad.isEmpty do
      throwError "Check: {thm} depends on the axioms {bad.toList}"
    logInfo m!"{p} is proved by {thm}"
  logInfo m!"Check: {props.size} properties, each proved with only {allowedAxioms}"

/-- The repository root: the nearest directory above `dir` that holds
`Cargo.toml` and `core/`. -/
partial def repoRoot (dir : System.FilePath) : IO System.FilePath := do
  if (← (dir / "Cargo.toml").pathExists) && (← (dir / "core").isDir) then return dir
  match dir.parent with
  | some p => if p == dir then throw (.userError "no repository root") else repoRoot p
  | none => throw (.userError "no repository root")

/-- True when `c` can be part of a Rust identifier. -/
def identChar (c : Char) : Bool := c.isAlphanum || c == '_'

/-- True when `line` contains `sym` as a whole identifier. -/
def hasIdent (line sym : String) : Bool :=
  let parts := line.splitOn sym
  (parts.zip parts.tail).any fun (pre, post) =>
    !(pre.toList.getLast?.any identChar) && !(post.toList.head?.any identChar)

/-- Fails unless each Rust citation in the environment names lines inside a
file of the repository, and those lines contain the cited symbol. -/
def checkCites : CommandElabM Unit := do
  let cites := Dsl.allCites (← getEnv)
  if cites.isEmpty then throwError "Check: no Rust citations"
  let root ← repoRoot (← IO.FS.realPath (← IO.currentDir))
  for c in cites do
    let some (path, a, b, sym) := Dsl.parseCite c.loc
      | throwError "Check: {c.decl} cites {c.loc}, which is not `path:line sym` or `path:start-end sym`"
    let file := root / path
    unless ← file.pathExists do
      throwError "Check: {c.decl} cites {c.loc}, but {path} does not exist"
    let lines ← IO.FS.lines file
    unless 1 ≤ a && a ≤ b && b ≤ lines.size do
      throwError "Check: {c.decl} cites {c.loc}, but {path} has {lines.size} lines"
    unless (lines.extract (a - 1) b).any (hasIdent · sym) do
      throwError "Check: {c.decl} cites {c.loc}, but lines {a}-{b} of {path} do not contain {sym}"
  logInfo m!"Check: {cites.size} Rust citations, each names a symbol inside its lines"

end TursoProtocols.Check
