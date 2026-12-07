;; A part that needs a capability this Pondra doesn't offer (`pondra:secret/secret@1.0.0`, step 15-4's next), as an extension
;; built for a later Pondra may: the host refuses it by the import's name (E5). Made by tools/extension_fixture.sh (wasm-tools
;; parse).
(component
  (import "pondra:secret/secret@1.0.0" (instance
    (export "value" (func (param "name" string) (result string)))
  ))
)
