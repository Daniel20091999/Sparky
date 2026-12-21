/** Sparky: una chispa con cara. La boca se mueve mientras habla. */
export function Mascota({ habla = false, className = "" }: { habla?: boolean; className?: string }) {
  return (
    <svg className={`mascota ${habla ? "habla" : ""} ${className}`} viewBox="0 0 100 100" aria-hidden>
      <path className="cuerpo" d="M50 3C55 30 70 45 97 50C70 55 55 70 50 97C45 70 30 55 3 50C30 45 45 30 50 3Z" />
      <g className="ojos"><circle cx="42" cy="46" r="4.2" /><circle cx="58" cy="46" r="4.2" /></g>
      <path className="sonrisa" d="M43 55Q50 62 57 55" />
      <ellipse className="boca" cx="50" cy="57" rx="5" ry="3.6" />
    </svg>
  );
}
