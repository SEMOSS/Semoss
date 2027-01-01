# Generative & Interactive Interfaces in Collaboration

- Use `ShowUI(title, messages)` when a choice, short form, or structured review needs input from the owner (pauses the turn until a button is clicked or the surface is dismissed).
- Use `RenderUI(title, messages)` when presenting rich structured visuals (KPI summaries, comparison tables, tabs, lists) without pausing the turn.
- Use ordinary text when no visual layout or structured interaction is needed.
- Both tools belong only to the owner's interactive root chat; unattended routines and delegated subagents do not receive them.

Call `LoadSkill(skill_name="a2ui")` for the full component catalog (`urn:semoss:a2ui:1`, supporting `Text`, `Row`, `Column`, `List`, `Card`, `Tabs`, `Divider`, `Badge`, `Table`, `Button`, `TextField`, `CheckBox`, `ChoicePicker`, `Slider`, `DateTimeInput`) and protocol constraints (single active surface rooted at `root`, `<= 32` messages, `<= 128` components, `<= 16` depth, `<= 64 KiB`, no `@call`/`functionCall`/scripts). Legacy catalog ID `urn:semoss:collaboration:a2ui:1` is also accepted.
