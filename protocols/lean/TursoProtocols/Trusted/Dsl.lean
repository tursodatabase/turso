import Lean

/-! # The small language of the trusted files

Each form here is a macro. It expands to the same Lean term that a person would
write by hand, so the proofs see no difference.

- `leaf name (rust := "path:line sym") ...` is a definition that models the
  Rust code at `path:line`. `sym` is a Rust identifier in the cited lines.
  `@[rust "path:line sym"]` gives the same citation to a type.
  `(rust := "path:line sym") e` is the value `e` with a citation for one part
  of a definition. `Check.lean` makes sure that each cited file exists and that
  the cited lines contain `sym`.
- `property Name (x : T) ... requires A B ensures C D` is the claim
  `∀ x ..., A → B → C ∧ D`. Write each assumption and each conclusion on its
  own line.
- `label ⟶ s` is one step with the label `label` to the state `s`. `no_step`
  is no step.
- `for i < n, steps` is the steps of each `i` below `n`.
- `setJob s i j` is the state `s` where connection `i` runs the job `j`.
- `a is_prefix_of b` is `a <+: b`. -/

namespace TursoProtocols.Dsl
open Lean Elab Command Term

/-! ## Citations of Rust code -/

/-- A citation of Rust code. `decl` is the declaration that holds it. `loc` is
`path:line sym` or `path:start-end sym`, with `path` relative to the repository
root. `sym` is a Rust identifier that the cited lines contain. -/
structure Cite where
  decl : Name
  loc : String
  deriving Inhabited

/-- All the citations of the imported files and of the current file. -/
initialize citeExt : SimplePersistentEnvExtension Cite (Array Cite) ←
  registerSimplePersistentEnvExtension {
    addEntryFn := Array.push
    addImportedFn := fun as => as.foldl (· ++ ·) #[] }

def addCite (decl : Name) (loc : String) : CoreM Unit :=
  modifyEnv (citeExt.addEntry · ⟨decl, loc⟩)

def allCites (env : Environment) : Array Cite := citeExt.getState env

/-- Splits `path:line sym` or `path:start-end sym` into the path, the line
range and the symbol. -/
def parseCite (loc : String) : Option (String × Nat × Nat × String) := do
  let [place, sym] := loc.splitOn " " | none
  guard (!sym.isEmpty)
  let [path, lines] := place.splitOn ":" | none
  match lines.splitOn "-" with
  | [a] => let a ← a.toNat?; pure (path, a, a, sym)
  | [a, b] => pure (path, ← a.toNat?, ← b.toNat?, sym)
  | _ => none

/-- `@[rust "path:line sym" ...]`: the declaration models the Rust code there. -/
syntax (name := rust) "rust " str+ : attr

def citesOf (strs : Array Syntax) : CoreM (Array String) :=
  strs.mapM fun s => match s.isStrLit? with
    | some l => pure l
    | none => throwError "rust: expected a string"

initialize registerBuiltinAttribute {
  name := `rust
  descr := "the Rust code that a declaration models"
  add := fun decl stx _ => do
    for l in ← citesOf stx[1].getArgs do addCite decl l }

/-- `(rust := "path:line sym") e` is `e`, with a citation of the Rust code that `e`
models. -/
syntax:lead (name := rustTerm) "(" "rust" " := " str+ ")" ppSpace term : term

@[term_elab rustTerm] def elabRustTerm : TermElab := fun stx ty? => do
  let decl := (← getDeclName?).getD .anonymous
  for l in ← citesOf stx[3].getArgs do addCite decl l
  elabTerm stx[5] ty?

/-- The attribute `@[rust locs]`. -/
def rustAttr (locs : Array Syntax) : TSyntax `attr :=
  ⟨Syntax.node .none (.str `TursoProtocols.Dsl "rust") #[Syntax.atom .none "rust", Syntax.node .none nullKind locs]⟩

/-- A definition that models the Rust code at the cited place. -/
syntax (name := leafCmd) (docComment)? "leaf " declId "(" "rust" " := " str+ ")" optDeclSig declVal : command

@[macro leafCmd] def expandLeaf : Macro := fun stx => do
  let doc? : Option (TSyntax ``Lean.Parser.Command.docComment) :=
    if stx[0].isNone then none else some ⟨stx[0][0]⟩
  let attr := rustAttr stx[6].getArgs
  let id : TSyntax ``Lean.Parser.Command.declId := ⟨stx[2]⟩
  let sig : TSyntax ``Lean.Parser.Command.optDeclSig := ⟨stx[8]⟩
  let val : TSyntax ``Lean.Parser.Command.declVal := ⟨stx[9]⟩
  `($[$doc?]? @[$attr:attr] def $id:declId $sig:optDeclSig $val:declVal)

/-! ## Properties -/

/-- The string literals in `stx`, in order. -/
partial def strLits (stx : Syntax) : Array Syntax :=
  if stx.isStrLit?.isSome then #[stx] else stx.getArgs.flatMap strLits

/-- A claim: for all the parameters, the `requires` lines give the `ensures`
lines. It expands to `def Name : Prop := ∀ params, A → B → C ∧ D`. For example,
`property P (x : Nat) requires A x  B x ensures C x  D x` (one term on each line)
is `def P : Prop := ∀ (x : Nat), A x → B x → C x ∧ D x`.
`Trusted/DslTest.lean` proves this expansion. -/
syntax (name := propertyCmd) (docComment)? "property " ident (atomic("(" "rust") " := " str+ ")")?
  ppIndent(bracketedBinder*)
  (ppLine "requires" many1Indent(term))? ppLine "ensures" many1Indent(term) : command

@[macro propertyCmd] def expandProperty : Macro := fun stx => do
  let concl := stx[7].getArgs.map (⟨·⟩ : Syntax → Term)
  let hyps := if stx[5].isNone then #[] else stx[5][1].getArgs.map (⟨·⟩ : Syntax → Term)
  let mut body := concl.back!
  for c in concl.pop.reverse do body ← `($c ∧ $body)
  for h in hyps.reverse do body ← `($h → $body)
  let binders := stx[4].getArgs.map (⟨·⟩ : Syntax → TSyntax ``Lean.Parser.Term.bracketedBinder)
  unless binders.isEmpty do body ← `(∀ $binders*, $body)
  let name : Ident := ⟨stx[2]⟩
  let doc? : Option (TSyntax ``Lean.Parser.Command.docComment) :=
    if stx[0].isNone then none else some ⟨stx[0][0]⟩
  if stx[3].isNone then
    `($[$doc?]? def $name : Prop := $body)
  else
    let attr := rustAttr (strLits stx[3])
    `($[$doc?]? @[$attr:attr] def $name : Prop := $body)

/-! ## Steps of the system -/

/-- `l ⟶ s`: one step with the label `l` to the state `s`. -/
notation:25 l:26 " ⟶ " s:25 => [(l, s)]

/-- No step. -/
syntax "no_step" : term
macro_rules | `(no_step) => `([])

/-- `for i < n, steps`: the steps of each `i` below `n`, in order. -/
syntax:lead "for " ident " < " term ", " term : term
macro_rules | `(for $i < $n, $body) => `((List.range $n).flatMap fun $i => $body)

/-- `setJob s i j`: the state `s` where connection `i` runs the job `j`. -/
syntax "setJob " term:max term:max term:max : term
macro_rules
  | `(setJob $s $i $j) =>
    `(($s).updConn $i fun k => { k with job := $j })

/-- `a is_prefix_of b`: the list `b` starts with the list `a`. -/
infix:50 " is_prefix_of " => List.IsPrefix

end TursoProtocols.Dsl
