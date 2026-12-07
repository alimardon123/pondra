;; A part that needs a capability this Pondra doesn't offer (`pondra:http/http@2.0.0`, as an extension built for a later
;; Pondra may need an import's `@2`): the host refuses it by the import's name (E5). Made by tools/extension_fixture.sh
;; (wasm-tools parse).
(component
  (import "pondra:http/http@2.0.0" (instance
    (export "get" (func (param "url" string) (result string)))
  ))
)
