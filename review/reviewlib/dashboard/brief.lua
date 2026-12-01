-- Preserve the review tool's disclosure sections while discarding other raw HTML.
local function safe_raw(el)
  if el.format == 'html' then
    local text = el.text:match('^%s*(.-)%s*$')
    if text == '</details>' then
      return el
    end
    if text:match('^<details><summary>[^<>]*</summary>$') then
      return el
    end
  end
  return {}
end

local function safe_link(el)
  local href = el.target:lower()
  if href:match('^https?://') or href:match('^#') then
    return el
  end
  return el.content
end

return {{RawBlock = safe_raw, RawInline = safe_raw, Link = safe_link,
         Image = function(el) return el.caption end}}
