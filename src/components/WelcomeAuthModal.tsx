import { useState } from 'react';
import { LogIn, ShieldCheck, UserRound } from 'lucide-react';
import { soundManager } from '../audio/soundEngine';

interface WelcomeAuthModalProps {
  onSignInGoogle: () => Promise<void>;
  onPlayAsGuest: () => void;
}

export function WelcomeAuthModal({
  onSignInGoogle,
  onPlayAsGuest,
}: WelcomeAuthModalProps) {
  const [busy, setBusy] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const handleGoogle = async () => {
    soundManager.unlock();
    soundManager.playUiSelect();
    setErrorMsg(null);
    setBusy(true);
    try {
      await onSignInGoogle();
    } catch (err) {
      const msg = err instanceof Error ? err.message : '';
      if (msg.includes('popup-closed-by-user') || msg.includes('cancelled-popup-request')) {
        setErrorMsg('Sign-in cancelled. Try again or continue as Guest.');
      } else {
        setErrorMsg('Could not sign in right now. You can play as Guest instead.');
      }
    } finally {
      setBusy(false);
    }
  };

  const handleGuest = () => {
    soundManager.unlock();
    soundManager.playUiSelect();
    onPlayAsGuest();
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-[#060911]/92 p-4">
      <div className="w-full max-w-sm max-h-[92dvh] overflow-y-auto rounded-2xl border-2 border-amber-400/60 bg-gradient-to-b from-[#17120c] via-[#0f1320] to-[#0a0d16] p-5 sm:p-6 text-center shadow-[0_24px_60px_rgba(0,0,0,0.85)]">
        <div className="mx-auto flex h-12 w-12 items-center justify-center rounded-full border border-amber-400/50 bg-amber-500/15 text-amber-300">
          <ShieldCheck className="h-6 w-6" />
        </div>

        <h2 className="font-display mt-3 text-2xl sm:text-3xl font-black italic uppercase tracking-wide text-amber-200">
          Welcome Fighter!
        </h2>
        <p className="mt-1.5 text-xs sm:text-sm text-slate-300">
          Sign in to save your trophies, titles &amp; rating across devices, or jump straight in as Guest.
        </p>

        {errorMsg && (
          <div className="mt-3 rounded-lg border border-rose-400/40 bg-rose-500/15 px-3 py-2 text-xs font-medium text-rose-200">
            {errorMsg}
          </div>
        )}

        <div className="mt-5 flex flex-col gap-2.5">
          <button
            type="button"
            disabled={busy}
            onClick={() => void handleGoogle()}
            className="flex w-full items-center justify-center gap-2.5 rounded-xl bg-amber-500 px-4 py-3 text-sm font-black uppercase tracking-wide text-slate-950 shadow-lg transition hover:bg-amber-400 active:scale-[0.98] disabled:opacity-60 cursor-pointer"
          >
            <LogIn className="h-4 w-4" />
            <span>{busy ? 'Signing in...' : 'Sign In with Google'}</span>
          </button>

          <button
            type="button"
            disabled={busy}
            onClick={handleGuest}
            className="flex w-full items-center justify-center gap-2 rounded-xl border border-white/20 bg-white/5 px-4 py-2.5 text-xs sm:text-sm font-bold uppercase tracking-wide text-slate-100 transition hover:bg-white/10 active:scale-[0.98] disabled:opacity-60 cursor-pointer"
          >
            <UserRound className="h-4 w-4 text-sky-300" />
            <span>Play as Guest</span>
          </button>
        </div>
      </div>
    </div>
  );
}
