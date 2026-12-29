// What a person types in the package box, as the requirements it names: `pandas matplotlib`,
// `pandas, scipy>=1.11`, or a pasted `pip install ...`. A comma inside a specifier
// (`numpy>=1,<3`) or extras (`uvicorn[http2, standard]`) splits nothing, nor does anything
// in a requirement with a URL or a marker.
export function packageNames(typed: string): string[] {
  const text = typed.trim().replace(/^[!%]?\s*(?:uv add|(?:uv )?pip3? install)\s+/, '')
  if (/[@;]/.test(text)) return [text]
  return text.split(/(?:\s*,\s*|\s+)(?=[A-Za-z])(?![^[\]]*\])/).filter((name) => name)
}
