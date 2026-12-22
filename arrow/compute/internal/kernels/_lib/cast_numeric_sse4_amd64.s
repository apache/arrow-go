	.text
	.intel_syntax noprefix
	.file	"cast_numeric.cc"
	.section	.rodata.cst8,"aM",@progbits,8
	.p2align	3                               # -- Begin function cast_type_numeric_sse4
.LCPI0_0:
	.quad	0x43e0000000000000              # double 9.2233720368547758E+18
	.section	.rodata.cst16,"aM",@progbits,16
	.p2align	4
.LCPI0_1:
	.byte	0                               # 0x0
	.byte	4                               # 0x4
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI0_3:
	.long	0x4f000000                      # float 2.14748365E+9
	.long	0x4f000000                      # float 2.14748365E+9
	.long	0x4f000000                      # float 2.14748365E+9
	.long	0x4f000000                      # float 2.14748365E+9
.LCPI0_4:
	.long	2147483648                      # 0x80000000
	.long	2147483648                      # 0x80000000
	.long	2147483648                      # 0x80000000
	.long	2147483648                      # 0x80000000
.LCPI0_5:
	.byte	0                               # 0x0
	.byte	8                               # 0x8
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI0_6:
	.quad	1                               # 0x1
	.quad	1                               # 0x1
.LCPI0_7:
	.quad	4841369599423283200             # 0x4330000000000000
	.quad	4841369599423283200             # 0x4330000000000000
.LCPI0_8:
	.quad	4985484787499139072             # 0x4530000000000000
	.quad	4985484787499139072             # 0x4530000000000000
.LCPI0_9:
	.quad	0x4530000000100000              # double 1.9342813118337666E+25
	.quad	0x4530000000100000              # double 1.9342813118337666E+25
.LCPI0_10:
	.long	1127219200                      # 0x43300000
	.long	1160773632                      # 0x45300000
	.long	0                               # 0x0
	.long	0                               # 0x0
.LCPI0_11:
	.quad	0x4330000000000000              # double 4503599627370496
	.quad	0x4530000000000000              # double 1.9342813113834067E+25
.LCPI0_12:
	.byte	0                               # 0x0
	.byte	1                               # 0x1
	.byte	4                               # 0x4
	.byte	5                               # 0x5
	.byte	8                               # 0x8
	.byte	9                               # 0x9
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	8                               # 0x8
	.byte	9                               # 0x9
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	12                              # 0xc
	.byte	13                              # 0xd
	.byte	14                              # 0xe
	.byte	15                              # 0xf
.LCPI0_13:
	.byte	0                               # 0x0
	.byte	4                               # 0x4
	.byte	8                               # 0x8
	.byte	12                              # 0xc
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
.LCPI0_14:
	.long	1258291200                      # 0x4b000000
	.long	1258291200                      # 0x4b000000
	.long	1258291200                      # 0x4b000000
	.long	1258291200                      # 0x4b000000
.LCPI0_15:
	.long	1392508928                      # 0x53000000
	.long	1392508928                      # 0x53000000
	.long	1392508928                      # 0x53000000
	.long	1392508928                      # 0x53000000
.LCPI0_16:
	.long	0x53000080                      # float 5.49764202E+11
	.long	0x53000080                      # float 5.49764202E+11
	.long	0x53000080                      # float 5.49764202E+11
	.long	0x53000080                      # float 5.49764202E+11
.LCPI0_17:
	.byte	0                               # 0x0
	.byte	2                               # 0x2
	.byte	4                               # 0x4
	.byte	6                               # 0x6
	.byte	8                               # 0x8
	.byte	10                              # 0xa
	.byte	12                              # 0xc
	.byte	14                              # 0xe
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.zero	1
	.section	.rodata.cst4,"aM",@progbits,4
	.p2align	2
.LCPI0_2:
	.long	0x5f000000                      # float 9.22337203E+18
	.text
	.globl	cast_type_numeric_sse4
	.p2align	4, 0x90
	.type	cast_type_numeric_sse4,@function
cast_type_numeric_sse4:                 # @cast_type_numeric_sse4
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
                                        # kill: def $esi killed $esi def $rsi
	cmp	edi, 6
	jg	.LBB0_12
# %bb.1:
	cmp	edi, 3
	jle	.LBB0_24
# %bb.2:
	cmp	edi, 4
	je	.LBB0_42
# %bb.3:
	cmp	edi, 5
	je	.LBB0_49
# %bb.4:
	cmp	edi, 6
	jne	.LBB0_992
# %bb.5:
	cmp	esi, 7
	jg	.LBB0_99
# %bb.6:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_167
# %bb.7:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_170
# %bb.8:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.9:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.10:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_11
# %bb.299:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_525
# %bb.300:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_525
.LBB0_11:
	xor	esi, esi
.LBB0_671:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_673
.LBB0_672:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_672
.LBB0_673:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_674:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_674
	jmp	.LBB0_992
.LBB0_12:
	cmp	edi, 8
	jle	.LBB0_33
# %bb.13:
	cmp	edi, 9
	je	.LBB0_56
# %bb.14:
	cmp	edi, 11
	je	.LBB0_63
# %bb.15:
	cmp	edi, 12
	jne	.LBB0_992
# %bb.16:
	cmp	esi, 6
	jg	.LBB0_85
# %bb.17:
	cmp	esi, 3
	jle	.LBB0_147
# %bb.18:
	cmp	esi, 4
	je	.LBB0_239
# %bb.19:
	cmp	esi, 5
	je	.LBB0_242
# %bb.20:
	cmp	esi, 6
	jne	.LBB0_992
# %bb.21:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.22:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_391
# %bb.23:
	xor	edi, edi
	jmp	.LBB0_393
.LBB0_24:
	cmp	edi, 2
	je	.LBB0_71
# %bb.25:
	cmp	edi, 3
	jne	.LBB0_992
# %bb.26:
	cmp	esi, 7
	jg	.LBB0_105
# %bb.27:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_173
# %bb.28:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_176
# %bb.29:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.30:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.31:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_32
# %bb.302:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_527
# %bb.303:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_527
.LBB0_32:
	xor	esi, esi
.LBB0_864:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB0_866
.LBB0_865:                              # =>This Inner Loop Header: Depth=1
	movsx	edi, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], edi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_865
.LBB0_866:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_867:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	movsx	eax, byte ptr [rdx + rsi + 1]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	movsx	eax, byte ptr [rdx + rsi + 2]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	movsx	eax, byte ptr [rdx + rsi + 3]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_867
	jmp	.LBB0_992
.LBB0_33:
	cmp	edi, 7
	je	.LBB0_78
# %bb.34:
	cmp	edi, 8
	jne	.LBB0_992
# %bb.35:
	cmp	esi, 7
	jg	.LBB0_111
# %bb.36:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_179
# %bb.37:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_182
# %bb.38:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.39:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.40:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_305
# %bb.41:
	xor	esi, esi
	jmp	.LBB0_617
.LBB0_42:
	cmp	esi, 7
	jg	.LBB0_117
# %bb.43:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_185
# %bb.44:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_188
# %bb.45:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.46:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.47:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_308
# %bb.48:
	xor	esi, esi
	jmp	.LBB0_622
.LBB0_49:
	cmp	esi, 7
	jg	.LBB0_123
# %bb.50:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_191
# %bb.51:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_194
# %bb.52:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.53:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.54:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_311
# %bb.55:
	xor	esi, esi
	jmp	.LBB0_627
.LBB0_56:
	cmp	esi, 7
	jg	.LBB0_129
# %bb.57:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_197
# %bb.58:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_200
# %bb.59:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.60:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.61:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_314
# %bb.62:
	xor	esi, esi
	jmp	.LBB0_632
.LBB0_63:
	cmp	esi, 6
	jg	.LBB0_92
# %bb.64:
	cmp	esi, 3
	jle	.LBB0_152
# %bb.65:
	cmp	esi, 4
	je	.LBB0_245
# %bb.66:
	cmp	esi, 5
	je	.LBB0_248
# %bb.67:
	cmp	esi, 6
	jne	.LBB0_992
# %bb.68:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.69:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_396
# %bb.70:
	xor	esi, esi
	jmp	.LBB0_795
.LBB0_71:
	cmp	esi, 7
	jg	.LBB0_135
# %bb.72:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_203
# %bb.73:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_206
# %bb.74:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.75:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.76:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_77
# %bb.317:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_530
# %bb.318:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_530
.LBB0_77:
	xor	esi, esi
.LBB0_872:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB0_874
.LBB0_873:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], edi
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_873
.LBB0_874:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_875:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_875
	jmp	.LBB0_992
.LBB0_78:
	cmp	esi, 7
	jg	.LBB0_141
# %bb.79:
	lea	eax, [rsi - 2]
	cmp	eax, 2
	jb	.LBB0_209
# %bb.80:
	lea	eax, [rsi - 4]
	cmp	eax, 2
	jb	.LBB0_212
# %bb.81:
	add	esi, -6
	cmp	esi, 2
	jae	.LBB0_992
# %bb.82:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.83:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_84
# %bb.320:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_533
# %bb.321:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_533
.LBB0_84:
	xor	esi, esi
.LBB0_681:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_683
.LBB0_682:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_682
.LBB0_683:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_684:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_684
	jmp	.LBB0_992
.LBB0_85:
	cmp	esi, 8
	jle	.LBB0_157
# %bb.86:
	cmp	esi, 9
	je	.LBB0_251
# %bb.87:
	cmp	esi, 11
	je	.LBB0_254
# %bb.88:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.89:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.90:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_91
# %bb.399:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_643
# %bb.400:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_643
.LBB0_91:
	xor	esi, esi
.LBB0_930:
	mov	edi, r9d
	sub	edi, esi
	mov	r8, rsi
	not	r8
	add	r8, r9
	and	rdi, 7
	je	.LBB0_932
.LBB0_931:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_931
.LBB0_932:
	cmp	r8, 7
	jb	.LBB0_992
.LBB0_933:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	mov	rax, qword ptr [rdx + 8*rsi + 32]
	mov	qword ptr [rcx + 8*rsi + 32], rax
	mov	rax, qword ptr [rdx + 8*rsi + 40]
	mov	qword ptr [rcx + 8*rsi + 40], rax
	mov	rax, qword ptr [rdx + 8*rsi + 48]
	mov	qword ptr [rcx + 8*rsi + 48], rax
	mov	rax, qword ptr [rdx + 8*rsi + 56]
	mov	qword ptr [rcx + 8*rsi + 56], rax
	add	rsi, 8
	cmp	r9, rsi
	jne	.LBB0_933
	jmp	.LBB0_992
.LBB0_92:
	cmp	esi, 8
	jle	.LBB0_162
# %bb.93:
	cmp	esi, 9
	je	.LBB0_257
# %bb.94:
	cmp	esi, 11
	je	.LBB0_260
# %bb.95:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.96:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.97:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_402
# %bb.98:
	xor	esi, esi
	jmp	.LBB0_800
.LBB0_99:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_215
# %bb.100:
	cmp	esi, 11
	je	.LBB0_263
# %bb.101:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.102:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.103:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_405
# %bb.104:
	xor	edi, edi
	jmp	.LBB0_407
.LBB0_105:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_218
# %bb.106:
	cmp	esi, 11
	je	.LBB0_266
# %bb.107:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.108:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.109:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_410
# %bb.110:
	xor	edi, edi
	jmp	.LBB0_412
.LBB0_111:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_221
# %bb.112:
	cmp	esi, 11
	je	.LBB0_269
# %bb.113:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.114:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.115:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_415
# %bb.116:
	xor	esi, esi
	jmp	.LBB0_805
.LBB0_117:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_224
# %bb.118:
	cmp	esi, 11
	je	.LBB0_272
# %bb.119:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.120:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.121:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_418
# %bb.122:
	xor	edi, edi
	jmp	.LBB0_420
.LBB0_123:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_227
# %bb.124:
	cmp	esi, 11
	je	.LBB0_275
# %bb.125:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.126:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.127:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_423
# %bb.128:
	xor	edi, edi
	jmp	.LBB0_425
.LBB0_129:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_230
# %bb.130:
	cmp	esi, 11
	je	.LBB0_278
# %bb.131:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.132:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.133:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	eax, esi
	and	eax, 3
	cmp	rdi, 3
	jae	.LBB0_428
# %bb.134:
	xor	edi, edi
	jmp	.LBB0_430
.LBB0_135:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_233
# %bb.136:
	cmp	esi, 11
	je	.LBB0_281
# %bb.137:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.138:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.139:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_433
# %bb.140:
	xor	edi, edi
	jmp	.LBB0_435
.LBB0_141:
	lea	eax, [rsi - 8]
	cmp	eax, 2
	jb	.LBB0_236
# %bb.142:
	cmp	esi, 11
	je	.LBB0_284
# %bb.143:
	cmp	esi, 12
	jne	.LBB0_992
# %bb.144:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.145:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	eax, esi
	and	eax, 3
	cmp	rdi, 3
	jae	.LBB0_438
# %bb.146:
	xor	edi, edi
	jmp	.LBB0_440
.LBB0_147:
	cmp	esi, 2
	je	.LBB0_287
# %bb.148:
	cmp	esi, 3
	jne	.LBB0_992
# %bb.149:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.150:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_151
# %bb.443:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_645
# %bb.444:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_645
.LBB0_151:
	xor	esi, esi
.LBB0_948:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_950
.LBB0_949:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_949
.LBB0_950:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_951:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	cvttsd2si	eax, qword ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	cvttsd2si	eax, qword ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	cvttsd2si	eax, qword ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_951
	jmp	.LBB0_992
.LBB0_152:
	cmp	esi, 2
	je	.LBB0_290
# %bb.153:
	cmp	esi, 3
	jne	.LBB0_992
# %bb.154:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.155:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_156
# %bb.446:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_648
# %bb.447:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_648
.LBB0_156:
	xor	esi, esi
.LBB0_956:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_958
.LBB0_957:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_957
.LBB0_958:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_959:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	cvttss2si	eax, dword ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	cvttss2si	eax, dword ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	cvttss2si	eax, dword ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_959
	jmp	.LBB0_992
.LBB0_157:
	cmp	esi, 7
	je	.LBB0_293
# %bb.158:
	cmp	esi, 8
	jne	.LBB0_992
# %bb.159:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.160:
	mov	r9d, r8d
	lea	rax, [r9 - 1]
	mov	r8d, r9d
	and	r8d, 3
	movabs	r10, -9223372036854775808
	cmp	rax, 3
	jae	.LBB0_449
# %bb.161:
	xor	eax, eax
	jmp	.LBB0_451
.LBB0_162:
	cmp	esi, 7
	je	.LBB0_296
# %bb.163:
	cmp	esi, 8
	jne	.LBB0_992
# %bb.164:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.165:
	mov	r9d, r8d
	lea	rax, [r9 - 1]
	mov	r8d, r9d
	and	r8d, 3
	cmp	rax, 3
	jae	.LBB0_454
# %bb.166:
	xor	edi, edi
	jmp	.LBB0_456
.LBB0_167:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.168:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_169
# %bb.323:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_535
# %bb.324:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_535
.LBB0_169:
	xor	esi, esi
.LBB0_880:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_882
.LBB0_881:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_881
.LBB0_882:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_883:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_883
	jmp	.LBB0_992
.LBB0_170:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.171:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_326
# %bb.172:
	xor	esi, esi
	jmp	.LBB0_637
.LBB0_173:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.174:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_175
# %bb.329:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_538
# %bb.330:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_538
.LBB0_175:
	xor	esi, esi
.LBB0_691:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_693
.LBB0_692:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_692
.LBB0_693:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_694:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_694
	jmp	.LBB0_992
.LBB0_176:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.177:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_178
# %bb.332:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_540
# %bb.333:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_540
.LBB0_178:
	xor	esi, esi
.LBB0_779:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB0_781
.LBB0_780:                              # =>This Inner Loop Header: Depth=1
	movsx	edi, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_780
.LBB0_781:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_782:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movsx	eax, byte ptr [rdx + rsi + 1]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movsx	eax, byte ptr [rdx + rsi + 2]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movsx	eax, byte ptr [rdx + rsi + 3]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_782
	jmp	.LBB0_992
.LBB0_179:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.180:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_181
# %bb.335:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_543
# %bb.336:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_543
.LBB0_181:
	xor	esi, esi
.LBB0_888:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_890
.LBB0_889:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_889
.LBB0_890:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_891:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_891
	jmp	.LBB0_992
.LBB0_182:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.183:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_338
# %bb.184:
	xor	esi, esi
	jmp	.LBB0_607
.LBB0_185:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.186:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_187
# %bb.341:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_546
# %bb.342:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_546
.LBB0_187:
	xor	esi, esi
.LBB0_896:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_898
.LBB0_897:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_897
.LBB0_898:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_899:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 2*rsi + 2]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 2*rsi + 4]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 2*rsi + 6]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_899
	jmp	.LBB0_992
.LBB0_188:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.189:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_190
# %bb.344:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_549
# %bb.345:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_549
.LBB0_190:
	xor	esi, esi
.LBB0_701:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_703
.LBB0_702:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_702
.LBB0_703:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_704:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movzx	eax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movzx	eax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_704
	jmp	.LBB0_992
.LBB0_191:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.192:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_193
# %bb.347:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_551
# %bb.348:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_551
.LBB0_193:
	xor	esi, esi
.LBB0_904:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_906
.LBB0_905:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_905
.LBB0_906:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_907:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 2*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 2*rsi + 2]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 2*rsi + 4]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 2*rsi + 6]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_907
	jmp	.LBB0_992
.LBB0_194:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.195:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_196
# %bb.350:
	lea	rax, [rdx + 2*r9]
	cmp	rax, rcx
	jbe	.LBB0_554
# %bb.351:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_554
.LBB0_196:
	xor	esi, esi
.LBB0_711:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_713
.LBB0_712:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_712
.LBB0_713:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_714:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, word ptr [rdx + 2*rsi + 2]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movzx	eax, word ptr [rdx + 2*rsi + 4]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movzx	eax, word ptr [rdx + 2*rsi + 6]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_714
	jmp	.LBB0_992
.LBB0_197:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.198:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_199
# %bb.353:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_556
# %bb.354:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_556
.LBB0_199:
	xor	esi, esi
.LBB0_912:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_914
.LBB0_913:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_913
.LBB0_914:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_915:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_915
	jmp	.LBB0_992
.LBB0_200:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.201:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_356
# %bb.202:
	xor	esi, esi
	jmp	.LBB0_642
.LBB0_203:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.204:
	mov	r9d, r8d
	cmp	r8d, 32
	jb	.LBB0_205
# %bb.359:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_559
# %bb.360:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_559
.LBB0_205:
	xor	esi, esi
.LBB0_721:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_723
.LBB0_722:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_722
.LBB0_723:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_724:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_724
	jmp	.LBB0_992
.LBB0_206:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.207:
	mov	r9d, r8d
	cmp	r8d, 16
	jb	.LBB0_208
# %bb.362:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_561
# %bb.363:
	lea	rax, [rcx + 2*r9]
	cmp	rax, rdx
	jbe	.LBB0_561
.LBB0_208:
	xor	esi, esi
.LBB0_787:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rax, r9
	and	rax, 3
	je	.LBB0_789
.LBB0_788:                              # =>This Inner Loop Header: Depth=1
	movzx	edi, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], di
	add	rsi, 1
	add	rax, -1
	jne	.LBB0_788
.LBB0_789:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_790:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	word ptr [rcx + 2*rsi], ax
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	word ptr [rcx + 2*rsi + 2], ax
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	word ptr [rcx + 2*rsi + 4], ax
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	word ptr [rcx + 2*rsi + 6], ax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_790
	jmp	.LBB0_992
.LBB0_209:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.210:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_211
# %bb.365:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_564
# %bb.366:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_564
.LBB0_211:
	xor	esi, esi
.LBB0_920:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_922
.LBB0_921:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_921
.LBB0_922:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_923:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	movzx	eax, byte ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	movzx	eax, byte ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	movzx	eax, byte ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_923
	jmp	.LBB0_992
.LBB0_212:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.213:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_368
# %bb.214:
	xor	esi, esi
	jmp	.LBB0_612
.LBB0_215:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.216:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_371
# %bb.217:
	xor	esi, esi
	jmp	.LBB0_573
.LBB0_218:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.219:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_220
# %bb.373:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_574
# %bb.374:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_574
.LBB0_220:
	xor	esi, esi
.LBB0_731:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_733
.LBB0_732:                              # =>This Inner Loop Header: Depth=1
	movsx	rax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_732
.LBB0_733:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_734:                              # =>This Inner Loop Header: Depth=1
	movsx	rax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	movsx	rax, byte ptr [rdx + rsi + 1]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	movsx	rax, byte ptr [rdx + rsi + 2]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	movsx	rax, byte ptr [rdx + rsi + 3]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_734
	jmp	.LBB0_992
.LBB0_221:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.222:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_223
# %bb.376:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_576
# %bb.377:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_576
.LBB0_223:
	xor	esi, esi
.LBB0_741:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_743
.LBB0_742:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_742
.LBB0_743:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_744:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_744
	jmp	.LBB0_992
.LBB0_224:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.225:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_379
# %bb.226:
	xor	esi, esi
	jmp	.LBB0_584
.LBB0_227:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.228:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_381
# %bb.229:
	xor	esi, esi
	jmp	.LBB0_591
.LBB0_230:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.231:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_232
# %bb.383:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_592
# %bb.384:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_592
.LBB0_232:
	xor	esi, esi
.LBB0_751:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_753
.LBB0_752:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_752
.LBB0_753:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_754:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	mov	rax, qword ptr [rdx + 8*rsi + 8]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	mov	rax, qword ptr [rdx + 8*rsi + 16]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	mov	rax, qword ptr [rdx + 8*rsi + 24]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_754
	jmp	.LBB0_992
.LBB0_233:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.234:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_235
# %bb.386:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_594
# %bb.387:
	lea	rax, [rcx + 8*r9]
	cmp	rax, rdx
	jbe	.LBB0_594
.LBB0_235:
	xor	esi, esi
.LBB0_761:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_763
.LBB0_762:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_762
.LBB0_763:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_764:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	movzx	eax, byte ptr [rdx + rsi + 1]
	mov	qword ptr [rcx + 8*rsi + 8], rax
	movzx	eax, byte ptr [rdx + rsi + 2]
	mov	qword ptr [rcx + 8*rsi + 16], rax
	movzx	eax, byte ptr [rdx + rsi + 3]
	mov	qword ptr [rcx + 8*rsi + 24], rax
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_764
	jmp	.LBB0_992
.LBB0_236:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.237:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_389
# %bb.238:
	xor	esi, esi
	jmp	.LBB0_602
.LBB0_239:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.240:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_459
# %bb.241:
	xor	esi, esi
	jmp	.LBB0_811
.LBB0_242:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.243:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_462
# %bb.244:
	xor	esi, esi
	jmp	.LBB0_816
.LBB0_245:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.246:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_465
# %bb.247:
	xor	esi, esi
	jmp	.LBB0_821
.LBB0_248:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.249:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_468
# %bb.250:
	xor	esi, esi
	jmp	.LBB0_826
.LBB0_251:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.252:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_471
# %bb.253:
	xor	edi, edi
	jmp	.LBB0_473
.LBB0_254:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.255:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_476
# %bb.256:
	xor	esi, esi
	jmp	.LBB0_831
.LBB0_257:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.258:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	r8d, esi
	and	r8d, 3
	cmp	rdi, 3
	jae	.LBB0_479
# %bb.259:
	xor	edi, edi
	jmp	.LBB0_481
.LBB0_260:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.261:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_262
# %bb.484:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_651
# %bb.485:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_651
.LBB0_262:
	xor	esi, esi
.LBB0_940:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 7
	je	.LBB0_942
.LBB0_941:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_941
.LBB0_942:
	cmp	r8, 7
	jb	.LBB0_992
.LBB0_943:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	mov	eax, dword ptr [rdx + 4*rsi + 4]
	mov	dword ptr [rcx + 4*rsi + 4], eax
	mov	eax, dword ptr [rdx + 4*rsi + 8]
	mov	dword ptr [rcx + 4*rsi + 8], eax
	mov	eax, dword ptr [rdx + 4*rsi + 12]
	mov	dword ptr [rcx + 4*rsi + 12], eax
	mov	eax, dword ptr [rdx + 4*rsi + 16]
	mov	dword ptr [rcx + 4*rsi + 16], eax
	mov	eax, dword ptr [rdx + 4*rsi + 20]
	mov	dword ptr [rcx + 4*rsi + 20], eax
	mov	eax, dword ptr [rdx + 4*rsi + 24]
	mov	dword ptr [rcx + 4*rsi + 24], eax
	mov	eax, dword ptr [rdx + 4*rsi + 28]
	mov	dword ptr [rcx + 4*rsi + 28], eax
	add	rsi, 8
	cmp	r9, rsi
	jne	.LBB0_943
	jmp	.LBB0_992
.LBB0_263:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.264:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_487
# %bb.265:
	xor	esi, esi
	jmp	.LBB0_836
.LBB0_266:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.267:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_268
# %bb.490:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_653
# %bb.491:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_653
.LBB0_268:
	xor	esi, esi
.LBB0_964:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_966
.LBB0_965:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_965
.LBB0_966:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_967:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi], xmm0
	movsx	eax, byte ptr [rdx + rsi + 1]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi + 4], xmm0
	movsx	eax, byte ptr [rdx + rsi + 2]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi + 8], xmm0
	movsx	eax, byte ptr [rdx + rsi + 3]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_967
	jmp	.LBB0_992
.LBB0_269:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.270:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_493
# %bb.271:
	xor	esi, esi
	jmp	.LBB0_843
.LBB0_272:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.273:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_496
# %bb.274:
	xor	esi, esi
	jmp	.LBB0_849
.LBB0_275:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.276:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_499
# %bb.277:
	xor	esi, esi
	jmp	.LBB0_854
.LBB0_278:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.279:
	mov	esi, r8d
	lea	rdi, [rsi - 1]
	mov	eax, esi
	and	eax, 3
	cmp	rdi, 3
	jae	.LBB0_502
# %bb.280:
	xor	edi, edi
	jmp	.LBB0_504
.LBB0_281:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.282:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_283
# %bb.507:
	lea	rax, [rdx + r9]
	cmp	rax, rcx
	jbe	.LBB0_656
# %bb.508:
	lea	rax, [rcx + 4*r9]
	cmp	rax, rdx
	jbe	.LBB0_656
.LBB0_283:
	xor	esi, esi
.LBB0_972:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_974
.LBB0_973:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_973
.LBB0_974:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_975:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi], xmm0
	movzx	eax, byte ptr [rdx + rsi + 1]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi + 4], xmm0
	movzx	eax, byte ptr [rdx + rsi + 2]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi + 8], xmm0
	movzx	eax, byte ptr [rdx + rsi + 3]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi + 12], xmm0
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_975
	jmp	.LBB0_992
.LBB0_284:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.285:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_510
# %bb.286:
	xor	esi, esi
	jmp	.LBB0_859
.LBB0_287:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.288:
	mov	r9d, r8d
	cmp	r8d, 4
	jb	.LBB0_289
# %bb.513:
	lea	rax, [rdx + 8*r9]
	cmp	rax, rcx
	jbe	.LBB0_659
# %bb.514:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_659
.LBB0_289:
	xor	esi, esi
.LBB0_980:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_982
.LBB0_981:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_981
.LBB0_982:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_983:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	byte ptr [rcx + rsi], al
	cvttsd2si	eax, qword ptr [rdx + 8*rsi + 8]
	mov	byte ptr [rcx + rsi + 1], al
	cvttsd2si	eax, qword ptr [rdx + 8*rsi + 16]
	mov	byte ptr [rcx + rsi + 2], al
	cvttsd2si	eax, qword ptr [rdx + 8*rsi + 24]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_983
	jmp	.LBB0_992
.LBB0_290:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.291:
	mov	r9d, r8d
	cmp	r8d, 8
	jb	.LBB0_292
# %bb.516:
	lea	rax, [rdx + 4*r9]
	cmp	rax, rcx
	jbe	.LBB0_662
# %bb.517:
	lea	rax, [rcx + r9]
	cmp	rax, rdx
	jbe	.LBB0_662
.LBB0_292:
	xor	esi, esi
.LBB0_988:
	mov	r8, rsi
	not	r8
	add	r8, r9
	mov	rdi, r9
	and	rdi, 3
	je	.LBB0_990
.LBB0_989:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	add	rsi, 1
	add	rdi, -1
	jne	.LBB0_989
.LBB0_990:
	cmp	r8, 3
	jb	.LBB0_992
.LBB0_991:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	byte ptr [rcx + rsi], al
	cvttss2si	eax, dword ptr [rdx + 4*rsi + 4]
	mov	byte ptr [rcx + rsi + 1], al
	cvttss2si	eax, dword ptr [rdx + 4*rsi + 8]
	mov	byte ptr [rcx + rsi + 2], al
	cvttss2si	eax, dword ptr [rdx + 4*rsi + 12]
	mov	byte ptr [rcx + rsi + 3], al
	add	rsi, 4
	cmp	r9, rsi
	jne	.LBB0_991
	jmp	.LBB0_992
.LBB0_293:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.294:
	mov	r9d, r8d
	cmp	r8d, 4
	jae	.LBB0_519
# %bb.295:
	xor	esi, esi
	jmp	.LBB0_769
.LBB0_296:
	test	r8d, r8d
	jle	.LBB0_992
# %bb.297:
	mov	r9d, r8d
	cmp	r8d, 8
	jae	.LBB0_522
# %bb.298:
	xor	esi, esi
	jmp	.LBB0_774
.LBB0_305:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_613
# %bb.306:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_307:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_307
	jmp	.LBB0_614
.LBB0_308:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_618
# %bb.309:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_310:                              # =>This Inner Loop Header: Depth=1
	pmovzxwd	xmm0, qword ptr [rdx + 2*rdi]   # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	pmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovzxwd	xmm0, qword ptr [rdx + 2*rdi + 16] # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	pmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 24] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_310
	jmp	.LBB0_619
.LBB0_311:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_623
# %bb.312:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_313:                              # =>This Inner Loop Header: Depth=1
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi + 16]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 24]
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_313
	jmp	.LBB0_624
.LBB0_314:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_628
# %bb.315:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_316:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_316
	jmp	.LBB0_629
.LBB0_326:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_633
# %bb.327:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_12] # xmm0 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15]
.LBB0_328:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + 2*rdi], xmm1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_328
	jmp	.LBB0_634
.LBB0_338:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_603
# %bb.339:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_340:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi + 8], xmm0
	movd	dword ptr [rcx + 2*rdi + 12], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_340
	jmp	.LBB0_604
.LBB0_356:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_638
# %bb.357:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_358:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi + 8], xmm0
	movd	dword ptr [rcx + 2*rdi + 12], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_358
	jmp	.LBB0_639
.LBB0_368:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_608
# %bb.369:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_12] # xmm0 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15]
.LBB0_370:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + 2*rdi], xmm1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_370
	jmp	.LBB0_609
.LBB0_371:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_567
# %bb.372:
	xor	eax, eax
	jmp	.LBB0_569
.LBB0_379:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_578
# %bb.380:
	xor	eax, eax
	jmp	.LBB0_580
.LBB0_381:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_585
# %bb.382:
	xor	eax, eax
	jmp	.LBB0_587
.LBB0_389:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_596
# %bb.390:
	xor	eax, eax
	jmp	.LBB0_598
.LBB0_525:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	rdi, rax
	shr	rdi, 3
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 24
	jae	.LBB0_665
# %bb.526:
	xor	eax, eax
	jmp	.LBB0_667
.LBB0_391:
	and	esi, -4
	xor	edi, edi
.LBB0_392:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	rax, qword ptr [rdx + 8*rdi]
	mov	dword ptr [rcx + 4*rdi], eax
	cvttsd2si	rax, qword ptr [rdx + 8*rdi + 8]
	mov	dword ptr [rcx + 4*rdi + 4], eax
	cvttsd2si	rax, qword ptr [rdx + 8*rdi + 16]
	mov	dword ptr [rcx + 4*rdi + 8], eax
	cvttsd2si	rax, qword ptr [rdx + 8*rdi + 24]
	mov	dword ptr [rcx + 4*rdi + 12], eax
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_392
.LBB0_393:
	test	r8, r8
	je	.LBB0_992
# %bb.394:
	lea	rcx, [rcx + 4*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	esi, esi
.LBB0_395:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	rax, qword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_395
	jmp	.LBB0_992
.LBB0_527:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_860
# %bb.528:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_529:                              # =>This Inner Loop Header: Depth=1
	pmovsxbd	xmm0, dword ptr [rdx + rdi]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 4]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovsxbd	xmm0, dword ptr [rdx + rdi + 8]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 12]
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_529
	jmp	.LBB0_861
.LBB0_396:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_791
# %bb.397:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movaps	xmm1, xmmword ptr [rip + .LCPI0_3] # xmm1 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	movaps	xmm2, xmmword ptr [rip + .LCPI0_4] # xmm2 = [2147483648,2147483648,2147483648,2147483648]
.LBB0_398:                              # =>This Inner Loop Header: Depth=1
	movups	xmm3, xmmword ptr [rdx + 4*rdi]
	movups	xmm4, xmmword ptr [rdx + 4*rdi + 16]
	movaps	xmm0, xmm3
	cmpltps	xmm0, xmm1
	cvttps2dq	xmm5, xmm3
	subps	xmm3, xmm1
	cvttps2dq	xmm3, xmm3
	xorps	xmm3, xmm2
	blendvps	xmm3, xmm5, xmm0
	movaps	xmm0, xmm4
	cmpltps	xmm0, xmm1
	cvttps2dq	xmm5, xmm4
	subps	xmm4, xmm1
	cvttps2dq	xmm4, xmm4
	xorps	xmm4, xmm2
	blendvps	xmm4, xmm5, xmm0
	movups	xmmword ptr [rcx + 4*rdi], xmm3
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm4
	movups	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	movaps	xmm0, xmm3
	cmpltps	xmm0, xmm1
	cvttps2dq	xmm4, xmm3
	subps	xmm3, xmm1
	cvttps2dq	xmm3, xmm3
	xorps	xmm3, xmm2
	blendvps	xmm3, xmm4, xmm0
	movups	xmm4, xmmword ptr [rdx + 4*rdi + 48]
	movaps	xmm0, xmm4
	cmpltps	xmm0, xmm1
	cvttps2dq	xmm5, xmm4
	subps	xmm4, xmm1
	cvttps2dq	xmm4, xmm4
	xorps	xmm4, xmm2
	blendvps	xmm4, xmm5, xmm0
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm3
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm4
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_398
	jmp	.LBB0_792
.LBB0_530:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_868
# %bb.531:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_532:                              # =>This Inner Loop Header: Depth=1
	pmovzxbd	xmm0, dword ptr [rdx + rdi]     # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	pmovzxbd	xmm1, dword ptr [rdx + rdi + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovzxbd	xmm0, dword ptr [rdx + rdi + 8] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	pmovzxbd	xmm1, dword ptr [rdx + rdi + 12] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	movdqu	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_532
	jmp	.LBB0_869
.LBB0_533:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	rdi, rax
	shr	rdi, 3
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 24
	jae	.LBB0_675
# %bb.534:
	xor	eax, eax
	jmp	.LBB0_677
.LBB0_402:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_796
# %bb.403:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_404:                              # =>This Inner Loop Header: Depth=1
	cvtps2pd	xmm0, qword ptr [rdx + 4*rdi]
	cvtps2pd	xmm1, qword ptr [rdx + 4*rdi + 8]
	movups	xmmword ptr [rcx + 8*rdi], xmm0
	movups	xmmword ptr [rcx + 8*rdi + 16], xmm1
	cvtps2pd	xmm0, qword ptr [rdx + 4*rdi + 16]
	cvtps2pd	xmm1, qword ptr [rdx + 4*rdi + 24]
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_404
	jmp	.LBB0_797
.LBB0_405:
	and	esi, -4
	xor	edi, edi
.LBB0_406:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rdi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, rax
	movsd	qword ptr [rcx + 8*rdi], xmm0
	mov	eax, dword ptr [rdx + 4*rdi + 4]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, rax
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	mov	eax, dword ptr [rdx + 4*rdi + 8]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, rax
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	mov	eax, dword ptr [rdx + 4*rdi + 12]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, rax
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_406
.LBB0_407:
	test	r8, r8
	je	.LBB0_992
# %bb.408:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 4*rdi]
	xor	esi, esi
.LBB0_409:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, rax
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_409
	jmp	.LBB0_992
.LBB0_410:
	and	esi, -4
	xor	edi, edi
.LBB0_411:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rdi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi], xmm0
	movsx	eax, byte ptr [rdx + rdi + 1]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	movsx	eax, byte ptr [rdx + rdi + 2]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	movsx	eax, byte ptr [rdx + rdi + 3]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_411
.LBB0_412:
	test	r8, r8
	je	.LBB0_992
# %bb.413:
	lea	rcx, [rcx + 8*rdi]
	add	rdx, rdi
	xor	esi, esi
.LBB0_414:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, byte ptr [rdx + rsi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_414
	jmp	.LBB0_992
.LBB0_415:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_801
# %bb.416:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	pxor	xmm0, xmm0
	movdqa	xmm1, xmmword ptr [rip + .LCPI0_7] # xmm1 = [4841369599423283200,4841369599423283200]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_8] # xmm2 = [4985484787499139072,4985484787499139072]
	movapd	xmm3, xmmword ptr [rip + .LCPI0_9] # xmm3 = [1.9342813118337666E+25,1.9342813118337666E+25]
.LBB0_417:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm4, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm5, xmmword ptr [rdx + 8*rdi + 16]
	movdqa	xmm6, xmm4
	pblendw	xmm6, xmm0, 204                 # xmm6 = xmm6[0,1],xmm0[2,3],xmm6[4,5],xmm0[6,7]
	por	xmm6, xmm1
	psrlq	xmm4, 32
	por	xmm4, xmm2
	subpd	xmm4, xmm3
	addpd	xmm4, xmm6
	movdqa	xmm6, xmm5
	pblendw	xmm6, xmm0, 204                 # xmm6 = xmm6[0,1],xmm0[2,3],xmm6[4,5],xmm0[6,7]
	por	xmm6, xmm1
	psrlq	xmm5, 32
	por	xmm5, xmm2
	subpd	xmm5, xmm3
	addpd	xmm5, xmm6
	movupd	xmmword ptr [rcx + 8*rdi], xmm4
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm5
	movdqu	xmm4, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm5, xmmword ptr [rdx + 8*rdi + 48]
	movdqa	xmm6, xmm4
	pblendw	xmm6, xmm0, 204                 # xmm6 = xmm6[0,1],xmm0[2,3],xmm6[4,5],xmm0[6,7]
	por	xmm6, xmm1
	psrlq	xmm4, 32
	por	xmm4, xmm2
	subpd	xmm4, xmm3
	addpd	xmm4, xmm6
	movdqa	xmm6, xmm5
	pblendw	xmm6, xmm0, 204                 # xmm6 = xmm6[0,1],xmm0[2,3],xmm6[4,5],xmm0[6,7]
	por	xmm6, xmm1
	psrlq	xmm5, 32
	por	xmm5, xmm2
	subpd	xmm5, xmm3
	addpd	xmm5, xmm6
	movupd	xmmword ptr [rcx + 8*rdi + 32], xmm4
	movupd	xmmword ptr [rcx + 8*rdi + 48], xmm5
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_417
	jmp	.LBB0_802
.LBB0_418:
	and	esi, -4
	xor	edi, edi
.LBB0_419:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rdi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi], xmm0
	movzx	eax, word ptr [rdx + 2*rdi + 2]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	movzx	eax, word ptr [rdx + 2*rdi + 4]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	movzx	eax, word ptr [rdx + 2*rdi + 6]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_419
.LBB0_420:
	test	r8, r8
	je	.LBB0_992
# %bb.421:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 2*rdi]
	xor	esi, esi
.LBB0_422:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_422
	jmp	.LBB0_992
.LBB0_423:
	and	esi, -4
	xor	edi, edi
.LBB0_424:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rdi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi], xmm0
	movsx	eax, word ptr [rdx + 2*rdi + 2]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	movsx	eax, word ptr [rdx + 2*rdi + 4]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	movsx	eax, word ptr [rdx + 2*rdi + 6]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_424
.LBB0_425:
	test	r8, r8
	je	.LBB0_992
# %bb.426:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 2*rdi]
	xor	esi, esi
.LBB0_427:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_427
	jmp	.LBB0_992
.LBB0_428:
	and	esi, -4
	xor	edi, edi
.LBB0_429:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, qword ptr [rdx + 8*rdi]
	movsd	qword ptr [rcx + 8*rdi], xmm0
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, qword ptr [rdx + 8*rdi + 8]
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, qword ptr [rdx + 8*rdi + 16]
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, qword ptr [rdx + 8*rdi + 24]
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_429
.LBB0_430:
	test	rax, rax
	je	.LBB0_992
# %bb.431:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	esi, esi
.LBB0_432:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, qword ptr [rdx + 8*rsi]
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	rax, rsi
	jne	.LBB0_432
	jmp	.LBB0_992
.LBB0_433:
	and	esi, -4
	xor	edi, edi
.LBB0_434:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rdi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi], xmm0
	movzx	eax, byte ptr [rdx + rdi + 1]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	movzx	eax, byte ptr [rdx + rdi + 2]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	movzx	eax, byte ptr [rdx + rdi + 3]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_434
.LBB0_435:
	test	r8, r8
	je	.LBB0_992
# %bb.436:
	lea	rcx, [rcx + 8*rdi]
	add	rdx, rdi
	xor	esi, esi
.LBB0_437:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, byte ptr [rdx + rsi]
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, eax
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_437
	jmp	.LBB0_992
.LBB0_438:
	and	esi, -4
	xor	edi, edi
.LBB0_439:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, dword ptr [rdx + 4*rdi]
	movsd	qword ptr [rcx + 8*rdi], xmm0
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, dword ptr [rdx + 4*rdi + 4]
	movsd	qword ptr [rcx + 8*rdi + 8], xmm0
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, dword ptr [rdx + 4*rdi + 8]
	movsd	qword ptr [rcx + 8*rdi + 16], xmm0
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, dword ptr [rdx + 4*rdi + 12]
	movsd	qword ptr [rcx + 8*rdi + 24], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_439
.LBB0_440:
	test	rax, rax
	je	.LBB0_992
# %bb.441:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 4*rdi]
	xor	esi, esi
.LBB0_442:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2sd	xmm0, dword ptr [rdx + 4*rsi]
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	rax, rsi
	jne	.LBB0_442
	jmp	.LBB0_992
.LBB0_449:
	and	r9d, -4
	xor	eax, eax
	movsd	xmm0, qword ptr [rip + .LCPI0_0] # xmm0 = mem[0],zero
.LBB0_450:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rdx + 8*rax]   # xmm1 = mem[0],zero
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rdi, xmm2
	xor	rdi, r10
	cvttsd2si	rsi, xmm1
	ucomisd	xmm0, xmm1
	cmovbe	rsi, rdi
	mov	qword ptr [rcx + 8*rax], rsi
	movsd	xmm1, qword ptr [rdx + 8*rax + 8] # xmm1 = mem[0],zero
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rsi, xmm2
	xor	rsi, r10
	cvttsd2si	rdi, xmm1
	ucomisd	xmm0, xmm1
	cmovbe	rdi, rsi
	mov	qword ptr [rcx + 8*rax + 8], rdi
	movsd	xmm1, qword ptr [rdx + 8*rax + 16] # xmm1 = mem[0],zero
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rsi, xmm2
	xor	rsi, r10
	cvttsd2si	rdi, xmm1
	ucomisd	xmm0, xmm1
	cmovbe	rdi, rsi
	mov	qword ptr [rcx + 8*rax + 16], rdi
	movsd	xmm1, qword ptr [rdx + 8*rax + 24] # xmm1 = mem[0],zero
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rsi, xmm2
	xor	rsi, r10
	cvttsd2si	rdi, xmm1
	ucomisd	xmm0, xmm1
	cmovbe	rdi, rsi
	mov	qword ptr [rcx + 8*rax + 24], rdi
	add	rax, 4
	cmp	r9, rax
	jne	.LBB0_450
.LBB0_451:
	test	r8, r8
	je	.LBB0_992
# %bb.452:
	lea	rcx, [rcx + 8*rax]
	lea	rax, [rdx + 8*rax]
	xor	edx, edx
	movsd	xmm0, qword ptr [rip + .LCPI0_0] # xmm0 = mem[0],zero
.LBB0_453:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm1, qword ptr [rax + 8*rdx]   # xmm1 = mem[0],zero
	movapd	xmm2, xmm1
	subsd	xmm2, xmm0
	cvttsd2si	rsi, xmm2
	xor	rsi, r10
	cvttsd2si	rdi, xmm1
	ucomisd	xmm0, xmm1
	cmovbe	rdi, rsi
	mov	qword ptr [rcx + 8*rdx], rdi
	add	rdx, 1
	cmp	r8, rdx
	jne	.LBB0_453
	jmp	.LBB0_992
.LBB0_454:
	and	r9d, -4
	xor	edi, edi
	movss	xmm0, dword ptr [rip + .LCPI0_2] # xmm0 = mem[0],zero,zero,zero
	movabs	r10, -9223372036854775808
.LBB0_455:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rdx + 4*rdi]   # xmm1 = mem[0],zero,zero,zero
	movaps	xmm2, xmm1
	subss	xmm2, xmm0
	cvttss2si	rsi, xmm2
	xor	rsi, r10
	cvttss2si	rax, xmm1
	ucomiss	xmm0, xmm1
	cmovbe	rax, rsi
	mov	qword ptr [rcx + 8*rdi], rax
	movss	xmm1, dword ptr [rdx + 4*rdi + 4] # xmm1 = mem[0],zero,zero,zero
	movaps	xmm2, xmm1
	subss	xmm2, xmm0
	cvttss2si	rax, xmm2
	xor	rax, r10
	cvttss2si	rsi, xmm1
	ucomiss	xmm0, xmm1
	cmovbe	rsi, rax
	mov	qword ptr [rcx + 8*rdi + 8], rsi
	movss	xmm1, dword ptr [rdx + 4*rdi + 8] # xmm1 = mem[0],zero,zero,zero
	movaps	xmm2, xmm1
	subss	xmm2, xmm0
	cvttss2si	rax, xmm2
	xor	rax, r10
	cvttss2si	rsi, xmm1
	ucomiss	xmm0, xmm1
	cmovbe	rsi, rax
	mov	qword ptr [rcx + 8*rdi + 16], rsi
	movss	xmm1, dword ptr [rdx + 4*rdi + 12] # xmm1 = mem[0],zero,zero,zero
	movaps	xmm2, xmm1
	subss	xmm2, xmm0
	cvttss2si	rax, xmm2
	xor	rax, r10
	cvttss2si	rsi, xmm1
	ucomiss	xmm0, xmm1
	cmovbe	rsi, rax
	mov	qword ptr [rcx + 8*rdi + 24], rsi
	add	rdi, 4
	cmp	r9, rdi
	jne	.LBB0_455
.LBB0_456:
	test	r8, r8
	je	.LBB0_992
# %bb.457:
	lea	rax, [rcx + 8*rdi]
	lea	rcx, [rdx + 4*rdi]
	xor	edx, edx
	movss	xmm0, dword ptr [rip + .LCPI0_2] # xmm0 = mem[0],zero,zero,zero
	movabs	r9, -9223372036854775808
.LBB0_458:                              # =>This Inner Loop Header: Depth=1
	movss	xmm1, dword ptr [rcx + 4*rdx]   # xmm1 = mem[0],zero,zero,zero
	movaps	xmm2, xmm1
	subss	xmm2, xmm0
	cvttss2si	rdi, xmm2
	xor	rdi, r9
	cvttss2si	rsi, xmm1
	ucomiss	xmm0, xmm1
	cmovbe	rsi, rdi
	mov	qword ptr [rax + 8*rdx], rsi
	add	rdx, 1
	cmp	r8, rdx
	jne	.LBB0_458
	jmp	.LBB0_992
.LBB0_535:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_876
# %bb.536:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_13] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_537:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	movd	dword ptr [rcx + rdi], xmm1
	movd	dword ptr [rcx + rdi + 4], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	movd	dword ptr [rcx + rdi + 8], xmm1
	movd	dword ptr [rcx + rdi + 12], xmm2
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_537
	jmp	.LBB0_877
.LBB0_538:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 96
	jae	.LBB0_685
# %bb.539:
	xor	eax, eax
	jmp	.LBB0_687
.LBB0_540:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_775
# %bb.541:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_542:                              # =>This Inner Loop Header: Depth=1
	pmovsxbw	xmm0, qword ptr [rdx + rdi]
	pmovsxbw	xmm1, qword ptr [rdx + rdi + 8]
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	pmovsxbw	xmm0, qword ptr [rdx + rdi + 16]
	pmovsxbw	xmm1, qword ptr [rdx + rdi + 24]
	movdqu	xmmword ptr [rcx + 2*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 48], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_542
	jmp	.LBB0_776
.LBB0_543:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_884
# %bb.544:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_5] # xmm0 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_545:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 2], xmm2, 0
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi + 4], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 6], xmm2, 0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_545
	jmp	.LBB0_885
.LBB0_546:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_892
# %bb.547:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_17] # xmm0 = <0,2,4,6,8,10,12,14,u,u,u,u,u,u,u,u>
.LBB0_548:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + rdi], xmm1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 48]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + rdi + 16], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_548
	jmp	.LBB0_893
.LBB0_549:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	rdi, rax
	shr	rdi, 4
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 48
	jae	.LBB0_695
# %bb.550:
	xor	eax, eax
	jmp	.LBB0_697
.LBB0_551:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_900
# %bb.552:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_17] # xmm0 = <0,2,4,6,8,10,12,14,u,u,u,u,u,u,u,u>
.LBB0_553:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 16]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + rdi], xmm1
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 2*rdi + 48]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	punpcklqdq	xmm1, xmm2              # xmm1 = xmm1[0],xmm2[0]
	movdqu	xmmword ptr [rcx + rdi + 16], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_553
	jmp	.LBB0_901
.LBB0_554:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	rdi, rax
	shr	rdi, 4
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 48
	jae	.LBB0_705
# %bb.555:
	xor	eax, eax
	jmp	.LBB0_707
.LBB0_556:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_908
# %bb.557:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_5] # xmm0 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_558:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 2], xmm2, 0
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi + 4], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 6], xmm2, 0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_558
	jmp	.LBB0_909
.LBB0_559:
	mov	esi, r9d
	and	esi, -32
	lea	rax, [rsi - 32]
	mov	rdi, rax
	shr	rdi, 5
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 96
	jae	.LBB0_715
# %bb.560:
	xor	eax, eax
	jmp	.LBB0_717
.LBB0_561:
	mov	esi, r9d
	and	esi, -16
	lea	rax, [rsi - 16]
	mov	r8, rax
	shr	r8, 4
	add	r8, 1
	test	rax, rax
	je	.LBB0_783
# %bb.562:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_563:                              # =>This Inner Loop Header: Depth=1
	pmovzxbw	xmm0, qword ptr [rdx + rdi]     # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	pmovzxbw	xmm1, qword ptr [rdx + rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
	pmovzxbw	xmm0, qword ptr [rdx + rdi + 16] # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	pmovzxbw	xmm1, qword ptr [rdx + rdi + 24] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	movdqu	xmmword ptr [rcx + 2*rdi + 32], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 48], xmm1
	add	rdi, 32
	add	rax, 2
	jne	.LBB0_563
	jmp	.LBB0_784
.LBB0_564:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_916
# %bb.565:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_13] # xmm0 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_566:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	movd	dword ptr [rcx + rdi], xmm1
	movd	dword ptr [rcx + rdi + 4], xmm2
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm2, xmmword ptr [rdx + 4*rdi + 48]
	pshufb	xmm1, xmm0
	pshufb	xmm2, xmm0
	movd	dword ptr [rcx + rdi + 8], xmm1
	movd	dword ptr [rcx + rdi + 12], xmm2
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_566
	jmp	.LBB0_917
.LBB0_574:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_725
# %bb.575:
	xor	eax, eax
	jmp	.LBB0_727
.LBB0_576:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_735
# %bb.577:
	xor	eax, eax
	jmp	.LBB0_737
.LBB0_592:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_745
# %bb.593:
	xor	eax, eax
	jmp	.LBB0_747
.LBB0_594:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_755
# %bb.595:
	xor	eax, eax
	jmp	.LBB0_757
.LBB0_459:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_807
# %bb.460:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_461:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	cvttpd2dq	xmm0, xmm0
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	cvttpd2dq	xmm1, xmm1
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi + 8], xmm0
	movd	dword ptr [rcx + 2*rdi + 12], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_461
	jmp	.LBB0_808
.LBB0_462:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_812
# %bb.463:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_464:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	cvttpd2dq	xmm0, xmm0
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	cvttpd2dq	xmm1, xmm1
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi + 8], xmm0
	movd	dword ptr [rcx + 2*rdi + 12], xmm1
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_464
	jmp	.LBB0_813
.LBB0_465:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_817
# %bb.466:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_467:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packusdw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packusdw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_467
	jmp	.LBB0_818
.LBB0_468:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_822
# %bb.469:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_470:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packssdw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packssdw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm0
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_470
	jmp	.LBB0_823
.LBB0_471:
	and	esi, -4
	xor	edi, edi
.LBB0_472:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	rax, qword ptr [rdx + 8*rdi]
	mov	qword ptr [rcx + 8*rdi], rax
	cvttsd2si	rax, qword ptr [rdx + 8*rdi + 8]
	mov	qword ptr [rcx + 8*rdi + 8], rax
	cvttsd2si	rax, qword ptr [rdx + 8*rdi + 16]
	mov	qword ptr [rcx + 8*rdi + 16], rax
	cvttsd2si	rax, qword ptr [rdx + 8*rdi + 24]
	mov	qword ptr [rcx + 8*rdi + 24], rax
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_472
.LBB0_473:
	test	r8, r8
	je	.LBB0_992
# %bb.474:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	esi, esi
.LBB0_475:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	rax, qword ptr [rdx + 8*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_475
	jmp	.LBB0_992
.LBB0_476:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_827
# %bb.477:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_478:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvtpd2ps	xmm0, xmm0
	cvtpd2ps	xmm1, xmm1
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	cvtpd2ps	xmm0, xmm0
	cvtpd2ps	xmm1, xmm1
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_478
	jmp	.LBB0_828
.LBB0_479:
	and	esi, -4
	xor	edi, edi
.LBB0_480:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	rax, dword ptr [rdx + 4*rdi]
	mov	qword ptr [rcx + 8*rdi], rax
	cvttss2si	rax, dword ptr [rdx + 4*rdi + 4]
	mov	qword ptr [rcx + 8*rdi + 8], rax
	cvttss2si	rax, dword ptr [rdx + 4*rdi + 8]
	mov	qword ptr [rcx + 8*rdi + 16], rax
	cvttss2si	rax, dword ptr [rdx + 4*rdi + 12]
	mov	qword ptr [rcx + 8*rdi + 24], rax
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_480
.LBB0_481:
	test	r8, r8
	je	.LBB0_992
# %bb.482:
	lea	rcx, [rcx + 8*rdi]
	lea	rdx, [rdx + 4*rdi]
	xor	esi, esi
.LBB0_483:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	rax, dword ptr [rdx + 4*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r8, rsi
	jne	.LBB0_483
	jmp	.LBB0_992
.LBB0_487:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_832
# %bb.488:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_14] # xmm0 = [1258291200,1258291200,1258291200,1258291200]
	movdqa	xmm1, xmmword ptr [rip + .LCPI0_15] # xmm1 = [1392508928,1392508928,1392508928,1392508928]
	movaps	xmm2, xmmword ptr [rip + .LCPI0_16] # xmm2 = [5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11]
.LBB0_489:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm3, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm4, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm5, xmm3
	pblendw	xmm5, xmm0, 170                 # xmm5 = xmm5[0],xmm0[1],xmm5[2],xmm0[3],xmm5[4],xmm0[5],xmm5[6],xmm0[7]
	psrld	xmm3, 16
	pblendw	xmm3, xmm1, 170                 # xmm3 = xmm3[0],xmm1[1],xmm3[2],xmm1[3],xmm3[4],xmm1[5],xmm3[6],xmm1[7]
	subps	xmm3, xmm2
	addps	xmm3, xmm5
	movdqa	xmm5, xmm4
	pblendw	xmm5, xmm0, 170                 # xmm5 = xmm5[0],xmm0[1],xmm5[2],xmm0[3],xmm5[4],xmm0[5],xmm5[6],xmm0[7]
	psrld	xmm4, 16
	pblendw	xmm4, xmm1, 170                 # xmm4 = xmm4[0],xmm1[1],xmm4[2],xmm1[3],xmm4[4],xmm1[5],xmm4[6],xmm1[7]
	subps	xmm4, xmm2
	addps	xmm4, xmm5
	movups	xmmword ptr [rcx + 4*rdi], xmm3
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm4
	movdqu	xmm3, xmmword ptr [rdx + 4*rdi + 32]
	movdqu	xmm4, xmmword ptr [rdx + 4*rdi + 48]
	movdqa	xmm5, xmm3
	pblendw	xmm5, xmm0, 170                 # xmm5 = xmm5[0],xmm0[1],xmm5[2],xmm0[3],xmm5[4],xmm0[5],xmm5[6],xmm0[7]
	psrld	xmm3, 16
	pblendw	xmm3, xmm1, 170                 # xmm3 = xmm3[0],xmm1[1],xmm3[2],xmm1[3],xmm3[4],xmm1[5],xmm3[6],xmm1[7]
	subps	xmm3, xmm2
	addps	xmm3, xmm5
	movdqa	xmm5, xmm4
	pblendw	xmm5, xmm0, 170                 # xmm5 = xmm5[0],xmm0[1],xmm5[2],xmm0[3],xmm5[4],xmm0[5],xmm5[6],xmm0[7]
	psrld	xmm4, 16
	pblendw	xmm4, xmm1, 170                 # xmm4 = xmm4[0],xmm1[1],xmm4[2],xmm1[3],xmm4[4],xmm1[5],xmm4[6],xmm1[7]
	subps	xmm4, xmm2
	addps	xmm4, xmm5
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm3
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm4
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_489
	jmp	.LBB0_833
.LBB0_493:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_837
# %bb.494:
	mov	r10, r8
	and	r10, -2
	neg	r10
	xor	edi, edi
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_6] # xmm2 = [1,1]
.LBB0_495:                              # =>This Inner Loop Header: Depth=1
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqa	xmm1, xmm0
	pand	xmm1, xmm2
	movdqa	xmm3, xmm0
	psrlq	xmm3, 1
	por	xmm3, xmm1
	pxor	xmm4, xmm4
	pcmpgtq	xmm4, xmm0
	blendvpd	xmm0, xmm3, xmm0
	pextrq	rax, xmm0, 1
	xorps	xmm5, xmm5
	cvtsi2ss	xmm5, rax
	movq	rax, xmm0
	xorps	xmm3, xmm3
	cvtsi2ss	xmm3, rax
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	insertps	xmm3, xmm5, 28                  # xmm3 = xmm3[0],xmm5[0],zero,zero
	movaps	xmm5, xmm3
	addps	xmm5, xmm3
	pshufd	xmm0, xmm4, 237                 # xmm0 = xmm4[1,3,2,3]
	blendvps	xmm3, xmm5, xmm0
	movdqa	xmm0, xmm1
	pand	xmm0, xmm2
	movdqa	xmm4, xmm1
	psrlq	xmm4, 1
	por	xmm4, xmm0
	xorps	xmm5, xmm5
	pcmpgtq	xmm5, xmm1
	movdqa	xmm0, xmm1
	blendvpd	xmm1, xmm4, xmm0
	pextrq	rax, xmm1, 1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, rax
	movq	rax, xmm1
	xorps	xmm1, xmm1
	cvtsi2ss	xmm1, rax
	insertps	xmm1, xmm0, 28                  # xmm1 = xmm1[0],xmm0[0],zero,zero
	movaps	xmm4, xmm1
	addps	xmm4, xmm1
	pshufd	xmm0, xmm5, 237                 # xmm0 = xmm5[1,3,2,3]
	blendvps	xmm1, xmm4, xmm0
	movlhps	xmm3, xmm1                      # xmm3 = xmm3[0],xmm1[0]
	movups	xmmword ptr [rcx + 4*rdi], xmm3
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movdqa	xmm1, xmm0
	pand	xmm1, xmm2
	movdqa	xmm3, xmm0
	psrlq	xmm3, 1
	por	xmm3, xmm1
	xorps	xmm4, xmm4
	pcmpgtq	xmm4, xmm0
	blendvpd	xmm0, xmm3, xmm0
	pextrq	rax, xmm0, 1
	xorps	xmm5, xmm5
	cvtsi2ss	xmm5, rax
	movq	rax, xmm0
	xorps	xmm3, xmm3
	cvtsi2ss	xmm3, rax
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	insertps	xmm3, xmm5, 28                  # xmm3 = xmm3[0],xmm5[0],zero,zero
	movaps	xmm5, xmm3
	addps	xmm5, xmm3
	pshufd	xmm0, xmm4, 237                 # xmm0 = xmm4[1,3,2,3]
	blendvps	xmm3, xmm5, xmm0
	movdqa	xmm0, xmm1
	pand	xmm0, xmm2
	movdqa	xmm4, xmm1
	psrlq	xmm4, 1
	por	xmm4, xmm0
	xorps	xmm5, xmm5
	pcmpgtq	xmm5, xmm1
	movdqa	xmm0, xmm1
	blendvpd	xmm1, xmm4, xmm0
	pextrq	rax, xmm1, 1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, rax
	movq	rax, xmm1
	xorps	xmm1, xmm1
	cvtsi2ss	xmm1, rax
	insertps	xmm1, xmm0, 28                  # xmm1 = xmm1[0],xmm0[0],zero,zero
	movaps	xmm4, xmm1
	addps	xmm4, xmm1
	pshufd	xmm0, xmm5, 237                 # xmm0 = xmm5[1,3,2,3]
	blendvps	xmm1, xmm4, xmm0
	movlhps	xmm3, xmm1                      # xmm3 = xmm3[0],xmm1[0]
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm3
	add	rdi, 8
	add	r10, 2
	jne	.LBB0_495
	jmp	.LBB0_838
.LBB0_496:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_845
# %bb.497:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_498:                              # =>This Inner Loop Header: Depth=1
	pmovzxwd	xmm0, qword ptr [rdx + 2*rdi]   # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	pmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovzxwd	xmm0, qword ptr [rdx + 2*rdi + 16] # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	pmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 24] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_498
	jmp	.LBB0_846
.LBB0_499:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_850
# %bb.500:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_501:                              # =>This Inner Loop Header: Depth=1
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi + 16]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 24]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_501
	jmp	.LBB0_851
.LBB0_502:
	and	esi, -4
	xor	edi, edi
.LBB0_503:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, qword ptr [rdx + 8*rdi]
	movss	dword ptr [rcx + 4*rdi], xmm0
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, qword ptr [rdx + 8*rdi + 8]
	movss	dword ptr [rcx + 4*rdi + 4], xmm0
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, qword ptr [rdx + 8*rdi + 16]
	movss	dword ptr [rcx + 4*rdi + 8], xmm0
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, qword ptr [rdx + 8*rdi + 24]
	movss	dword ptr [rcx + 4*rdi + 12], xmm0
	add	rdi, 4
	cmp	rsi, rdi
	jne	.LBB0_503
.LBB0_504:
	test	rax, rax
	je	.LBB0_992
# %bb.505:
	lea	rcx, [rcx + 4*rdi]
	lea	rdx, [rdx + 8*rdi]
	xor	esi, esi
.LBB0_506:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, qword ptr [rdx + 8*rsi]
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	rax, rsi
	jne	.LBB0_506
	jmp	.LBB0_992
.LBB0_510:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_855
# %bb.511:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_512:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_512
	jmp	.LBB0_856
.LBB0_519:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_765
# %bb.520:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_521:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
	movupd	xmm0, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 48]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_521
	jmp	.LBB0_766
.LBB0_522:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_770
# %bb.523:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_524:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	movupd	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_524
	jmp	.LBB0_771
.LBB0_567:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_568:                              # =>This Inner Loop Header: Depth=1
	pmovzxdq	xmm0, qword ptr [rdx + 4*rax]   # xmm0 = mem[0],zero,mem[1],zero
	pmovzxdq	xmm1, qword ptr [rdx + 4*rax + 8] # xmm1 = mem[0],zero,mem[1],zero
	movdqu	xmmword ptr [rcx + 8*rax], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 16], xmm1
	pmovzxdq	xmm0, qword ptr [rdx + 4*rax + 16] # xmm0 = mem[0],zero,mem[1],zero
	pmovzxdq	xmm1, qword ptr [rdx + 4*rax + 24] # xmm1 = mem[0],zero,mem[1],zero
	movdqu	xmmword ptr [rcx + 8*rax + 32], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 48], xmm1
	pmovzxdq	xmm0, qword ptr [rdx + 4*rax + 32] # xmm0 = mem[0],zero,mem[1],zero
	pmovzxdq	xmm1, qword ptr [rdx + 4*rax + 40] # xmm1 = mem[0],zero,mem[1],zero
	movdqu	xmmword ptr [rcx + 8*rax + 64], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 80], xmm1
	pmovzxdq	xmm0, qword ptr [rdx + 4*rax + 48] # xmm0 = mem[0],zero,mem[1],zero
	pmovzxdq	xmm1, qword ptr [rdx + 4*rax + 56] # xmm1 = mem[0],zero,mem[1],zero
	movdqu	xmmword ptr [rcx + 8*rax + 96], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_568
.LBB0_569:
	test	r8, r8
	je	.LBB0_572
# %bb.570:
	lea	rax, [4*rax + 8]
	neg	r8
.LBB0_571:                              # =>This Inner Loop Header: Depth=1
	pmovzxdq	xmm0, qword ptr [rdx + rax - 8] # xmm0 = mem[0],zero,mem[1],zero
	pmovzxdq	xmm1, qword ptr [rdx + rax]     # xmm1 = mem[0],zero,mem[1],zero
	movdqu	xmmword ptr [rcx + 2*rax - 16], xmm0
	movdqu	xmmword ptr [rcx + 2*rax], xmm1
	add	rax, 16
	inc	r8
	jne	.LBB0_571
.LBB0_572:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_573:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_573
	jmp	.LBB0_992
.LBB0_578:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_579:                              # =>This Inner Loop Header: Depth=1
	pmovzxwq	xmm0, dword ptr [rdx + 2*rax]   # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	pmovzxwq	xmm1, dword ptr [rdx + 2*rax + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 16], xmm1
	pmovzxwq	xmm0, dword ptr [rdx + 2*rax + 8] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	pmovzxwq	xmm1, dword ptr [rdx + 2*rax + 12] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax + 32], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 48], xmm1
	pmovzxwq	xmm0, dword ptr [rdx + 2*rax + 16] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	pmovzxwq	xmm1, dword ptr [rdx + 2*rax + 20] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax + 64], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 80], xmm1
	pmovzxwq	xmm0, dword ptr [rdx + 2*rax + 24] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	pmovzxwq	xmm1, dword ptr [rdx + 2*rax + 28] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax + 96], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_579
.LBB0_580:
	test	r8, r8
	je	.LBB0_583
# %bb.581:
	lea	rdi, [rcx + 8*rax]
	add	rdi, 16
	lea	r10, [rdx + 2*rax]
	add	r10, 4
	xor	eax, eax
.LBB0_582:                              # =>This Inner Loop Header: Depth=1
	pmovzxwq	xmm0, dword ptr [r10 + 8*rax - 4] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	pmovzxwq	xmm1, dword ptr [r10 + 8*rax]   # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero
	movdqu	xmmword ptr [rdi - 16], xmm0
	movdqu	xmmword ptr [rdi], xmm1
	add	rdi, 32
	add	rax, 1
	cmp	r8, rax
	jne	.LBB0_582
.LBB0_583:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_584:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_584
	jmp	.LBB0_992
.LBB0_585:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_586:                              # =>This Inner Loop Header: Depth=1
	pmovsxwq	xmm0, dword ptr [rdx + 2*rax]
	pmovsxwq	xmm1, dword ptr [rdx + 2*rax + 4]
	movdqu	xmmword ptr [rcx + 8*rax], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 16], xmm1
	pmovsxwq	xmm0, dword ptr [rdx + 2*rax + 8]
	pmovsxwq	xmm1, dword ptr [rdx + 2*rax + 12]
	movdqu	xmmword ptr [rcx + 8*rax + 32], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 48], xmm1
	pmovsxwq	xmm0, dword ptr [rdx + 2*rax + 16]
	pmovsxwq	xmm1, dword ptr [rdx + 2*rax + 20]
	movdqu	xmmword ptr [rcx + 8*rax + 64], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 80], xmm1
	pmovsxwq	xmm0, dword ptr [rdx + 2*rax + 24]
	pmovsxwq	xmm1, dword ptr [rdx + 2*rax + 28]
	movdqu	xmmword ptr [rcx + 8*rax + 96], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_586
.LBB0_587:
	test	r8, r8
	je	.LBB0_590
# %bb.588:
	lea	rdi, [rcx + 8*rax]
	add	rdi, 16
	lea	r10, [rdx + 2*rax]
	add	r10, 4
	xor	eax, eax
.LBB0_589:                              # =>This Inner Loop Header: Depth=1
	pmovsxwq	xmm0, dword ptr [r10 + 8*rax - 4]
	pmovsxwq	xmm1, dword ptr [r10 + 8*rax]
	movdqu	xmmword ptr [rdi - 16], xmm0
	movdqu	xmmword ptr [rdi], xmm1
	add	rdi, 32
	add	rax, 1
	cmp	r8, rax
	jne	.LBB0_589
.LBB0_590:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_591:                              # =>This Inner Loop Header: Depth=1
	movsx	rax, word ptr [rdx + 2*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_591
	jmp	.LBB0_992
.LBB0_596:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_597:                              # =>This Inner Loop Header: Depth=1
	pmovsxdq	xmm0, qword ptr [rdx + 4*rax]
	pmovsxdq	xmm1, qword ptr [rdx + 4*rax + 8]
	movdqu	xmmword ptr [rcx + 8*rax], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 16], xmm1
	pmovsxdq	xmm0, qword ptr [rdx + 4*rax + 16]
	pmovsxdq	xmm1, qword ptr [rdx + 4*rax + 24]
	movdqu	xmmword ptr [rcx + 8*rax + 32], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 48], xmm1
	pmovsxdq	xmm0, qword ptr [rdx + 4*rax + 32]
	pmovsxdq	xmm1, qword ptr [rdx + 4*rax + 40]
	movdqu	xmmword ptr [rcx + 8*rax + 64], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 80], xmm1
	pmovsxdq	xmm0, qword ptr [rdx + 4*rax + 48]
	pmovsxdq	xmm1, qword ptr [rdx + 4*rax + 56]
	movdqu	xmmword ptr [rcx + 8*rax + 96], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_597
.LBB0_598:
	test	r8, r8
	je	.LBB0_601
# %bb.599:
	lea	rax, [4*rax + 8]
	neg	r8
.LBB0_600:                              # =>This Inner Loop Header: Depth=1
	pmovsxdq	xmm0, qword ptr [rdx + rax - 8]
	pmovsxdq	xmm1, qword ptr [rdx + rax]
	movdqu	xmmword ptr [rcx + 2*rax - 16], xmm0
	movdqu	xmmword ptr [rcx + 2*rax], xmm1
	add	rax, 16
	inc	r8
	jne	.LBB0_600
.LBB0_601:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_602:                              # =>This Inner Loop Header: Depth=1
	movsxd	rax, dword ptr [rdx + 4*rsi]
	mov	qword ptr [rcx + 8*rsi], rax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_602
	jmp	.LBB0_992
.LBB0_603:
	xor	edi, edi
.LBB0_604:
	test	r8b, 1
	je	.LBB0_606
# %bb.605:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
.LBB0_606:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_607:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_607
	jmp	.LBB0_992
.LBB0_608:
	xor	edi, edi
.LBB0_609:
	test	r8b, 1
	je	.LBB0_611
# %bb.610:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_12] # xmm2 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15]
	pshufb	xmm0, xmm2
	pshufb	xmm1, xmm2
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
.LBB0_611:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_612:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_612
	jmp	.LBB0_992
.LBB0_613:
	xor	edi, edi
.LBB0_614:
	test	r8b, 1
	je	.LBB0_616
# %bb.615:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
.LBB0_616:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_617:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_617
	jmp	.LBB0_992
.LBB0_618:
	xor	edi, edi
.LBB0_619:
	test	r8b, 1
	je	.LBB0_621
# %bb.620:
	pmovzxwd	xmm0, qword ptr [rdx + 2*rdi]   # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	pmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_621:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_622:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_622
	jmp	.LBB0_992
.LBB0_623:
	xor	edi, edi
.LBB0_624:
	test	r8b, 1
	je	.LBB0_626
# %bb.625:
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_626:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_627:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_627
	jmp	.LBB0_992
.LBB0_628:
	xor	edi, edi
.LBB0_629:
	test	r8b, 1
	je	.LBB0_631
# %bb.630:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
.LBB0_631:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_632:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_632
	jmp	.LBB0_992
.LBB0_633:
	xor	edi, edi
.LBB0_634:
	test	r8b, 1
	je	.LBB0_636
# %bb.635:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_12] # xmm2 = [0,1,4,5,8,9,12,13,8,9,12,13,12,13,14,15]
	pshufb	xmm0, xmm2
	pshufb	xmm1, xmm2
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
.LBB0_636:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_637:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_637
	jmp	.LBB0_992
.LBB0_638:
	xor	edi, edi
.LBB0_639:
	test	r8b, 1
	je	.LBB0_641
# %bb.640:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pshufd	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3]
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshufd	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
.LBB0_641:
	cmp	rsi, r9
	je	.LBB0_992
	.p2align	4, 0x90
.LBB0_642:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_642
	jmp	.LBB0_992
.LBB0_643:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	rdi, rax
	shr	rdi, 2
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 12
	jae	.LBB0_924
# %bb.644:
	xor	eax, eax
	jmp	.LBB0_926
.LBB0_645:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_944
# %bb.646:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_1] # xmm0 = <0,4,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_647:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 8*rdi]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm1, xmm1
	cvttpd2dq	xmm2, xmm2
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 2], xmm2, 0
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	cvttpd2dq	xmm1, xmm1
	cvttpd2dq	xmm2, xmm2
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi + 4], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 6], xmm2, 0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_647
	jmp	.LBB0_945
.LBB0_648:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_952
# %bb.649:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_650:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	movd	dword ptr [rcx + rdi], xmm0
	movd	dword ptr [rcx + rdi + 4], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	cvttps2dq	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	movd	dword ptr [rcx + rdi + 8], xmm0
	movd	dword ptr [rcx + rdi + 12], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_650
	jmp	.LBB0_953
.LBB0_651:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	rdi, rax
	shr	rdi, 3
	add	rdi, 1
	mov	r8d, edi
	and	r8d, 3
	cmp	rax, 24
	jae	.LBB0_934
# %bb.652:
	xor	eax, eax
	jmp	.LBB0_936
.LBB0_653:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_960
# %bb.654:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_655:                              # =>This Inner Loop Header: Depth=1
	pmovsxbd	xmm0, dword ptr [rdx + rdi]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 4]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovsxbd	xmm0, dword ptr [rdx + rdi + 8]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 12]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_655
	jmp	.LBB0_961
.LBB0_656:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_968
# %bb.657:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_658:                              # =>This Inner Loop Header: Depth=1
	pmovzxbd	xmm0, dword ptr [rdx + rdi]     # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	pmovzxbd	xmm1, dword ptr [rdx + rdi + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
	pmovzxbd	xmm0, dword ptr [rdx + rdi + 8] # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	pmovzxbd	xmm1, dword ptr [rdx + rdi + 12] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi + 32], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 48], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_658
	jmp	.LBB0_969
.LBB0_659:
	mov	esi, r9d
	and	esi, -4
	lea	rax, [rsi - 4]
	mov	r8, rax
	shr	r8, 2
	add	r8, 1
	test	rax, rax
	je	.LBB0_976
# %bb.660:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
	movdqa	xmm0, xmmword ptr [rip + .LCPI0_1] # xmm0 = <0,4,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
.LBB0_661:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm1, xmmword ptr [rdx + 8*rdi]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm1, xmm1
	cvttpd2dq	xmm2, xmm2
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 2], xmm2, 0
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 32]
	movupd	xmm2, xmmword ptr [rdx + 8*rdi + 48]
	cvttpd2dq	xmm1, xmm1
	cvttpd2dq	xmm2, xmm2
	pshufb	xmm1, xmm0
	pextrw	word ptr [rcx + rdi + 4], xmm1, 0
	pshufb	xmm2, xmm0
	pextrw	word ptr [rcx + rdi + 6], xmm2, 0
	add	rdi, 8
	add	rax, 2
	jne	.LBB0_661
	jmp	.LBB0_977
.LBB0_662:
	mov	esi, r9d
	and	esi, -8
	lea	rax, [rsi - 8]
	mov	r8, rax
	shr	r8, 3
	add	r8, 1
	test	rax, rax
	je	.LBB0_984
# %bb.663:
	mov	rax, r8
	and	rax, -2
	neg	rax
	xor	edi, edi
.LBB0_664:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	packusdw	xmm0, xmm0
	packuswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packusdw	xmm1, xmm1
	packuswb	xmm1, xmm1
	movd	dword ptr [rcx + rdi], xmm0
	movd	dword ptr [rcx + rdi + 4], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rdi + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 48]
	cvttps2dq	xmm0, xmm0
	packusdw	xmm0, xmm0
	packuswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packusdw	xmm1, xmm1
	packuswb	xmm1, xmm1
	movd	dword ptr [rcx + rdi + 8], xmm0
	movd	dword ptr [rcx + rdi + 12], xmm1
	add	rdi, 16
	add	rax, 2
	jne	.LBB0_664
	jmp	.LBB0_985
.LBB0_665:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_666:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rax]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 16]
	movups	xmmword ptr [rcx + 4*rax], xmm0
	movups	xmmword ptr [rcx + 4*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 48]
	movups	xmmword ptr [rcx + 4*rax + 32], xmm0
	movups	xmmword ptr [rcx + 4*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 80]
	movups	xmmword ptr [rcx + 4*rax + 64], xmm0
	movups	xmmword ptr [rcx + 4*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 4*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 4*rax + 112]
	movupd	xmmword ptr [rcx + 4*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 112], xmm1
	add	rax, 32
	add	rdi, 4
	jne	.LBB0_666
.LBB0_667:
	test	r8, r8
	je	.LBB0_670
# %bb.668:
	lea	rax, [4*rax + 16]
	neg	r8
.LBB0_669:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_669
.LBB0_670:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_671
.LBB0_675:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_676:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rax]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 16]
	movups	xmmword ptr [rcx + 4*rax], xmm0
	movups	xmmword ptr [rcx + 4*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 48]
	movups	xmmword ptr [rcx + 4*rax + 32], xmm0
	movups	xmmword ptr [rcx + 4*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 80]
	movups	xmmword ptr [rcx + 4*rax + 64], xmm0
	movups	xmmword ptr [rcx + 4*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 4*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 4*rax + 112]
	movupd	xmmword ptr [rcx + 4*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 112], xmm1
	add	rax, 32
	add	rdi, 4
	jne	.LBB0_676
.LBB0_677:
	test	r8, r8
	je	.LBB0_680
# %bb.678:
	lea	rax, [4*rax + 16]
	neg	r8
.LBB0_679:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_679
.LBB0_680:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_681
.LBB0_685:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_686:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + rax]
	movups	xmm1, xmmword ptr [rdx + rax + 16]
	movups	xmmword ptr [rcx + rax], xmm0
	movups	xmmword ptr [rcx + rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + rax + 32]
	movups	xmm1, xmmword ptr [rdx + rax + 48]
	movups	xmmword ptr [rcx + rax + 32], xmm0
	movups	xmmword ptr [rcx + rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + rax + 64]
	movups	xmm1, xmmword ptr [rdx + rax + 80]
	movups	xmmword ptr [rcx + rax + 64], xmm0
	movups	xmmword ptr [rcx + rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + rax + 96]
	movupd	xmm1, xmmword ptr [rdx + rax + 112]
	movupd	xmmword ptr [rcx + rax + 96], xmm0
	movupd	xmmword ptr [rcx + rax + 112], xmm1
	sub	rax, -128
	add	rdi, 4
	jne	.LBB0_686
.LBB0_687:
	test	r8, r8
	je	.LBB0_690
# %bb.688:
	add	rax, 16
	neg	r8
.LBB0_689:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_689
.LBB0_690:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_691
.LBB0_695:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_696:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 2*rax]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 16]
	movups	xmmword ptr [rcx + 2*rax], xmm0
	movups	xmmword ptr [rcx + 2*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 2*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 48]
	movups	xmmword ptr [rcx + 2*rax + 32], xmm0
	movups	xmmword ptr [rcx + 2*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 2*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 80]
	movups	xmmword ptr [rcx + 2*rax + 64], xmm0
	movups	xmmword ptr [rcx + 2*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 2*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 2*rax + 112]
	movupd	xmmword ptr [rcx + 2*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 112], xmm1
	add	rax, 64
	add	rdi, 4
	jne	.LBB0_696
.LBB0_697:
	test	r8, r8
	je	.LBB0_700
# %bb.698:
	add	rax, rax
	add	rax, 16
	neg	r8
.LBB0_699:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_699
.LBB0_700:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_701
.LBB0_705:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_706:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 2*rax]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 16]
	movups	xmmword ptr [rcx + 2*rax], xmm0
	movups	xmmword ptr [rcx + 2*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 2*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 48]
	movups	xmmword ptr [rcx + 2*rax + 32], xmm0
	movups	xmmword ptr [rcx + 2*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 2*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 2*rax + 80]
	movups	xmmword ptr [rcx + 2*rax + 64], xmm0
	movups	xmmword ptr [rcx + 2*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 2*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 2*rax + 112]
	movupd	xmmword ptr [rcx + 2*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 2*rax + 112], xmm1
	add	rax, 64
	add	rdi, 4
	jne	.LBB0_706
.LBB0_707:
	test	r8, r8
	je	.LBB0_710
# %bb.708:
	add	rax, rax
	add	rax, 16
	neg	r8
.LBB0_709:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_709
.LBB0_710:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_711
.LBB0_715:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_716:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + rax]
	movups	xmm1, xmmword ptr [rdx + rax + 16]
	movups	xmmword ptr [rcx + rax], xmm0
	movups	xmmword ptr [rcx + rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + rax + 32]
	movups	xmm1, xmmword ptr [rdx + rax + 48]
	movups	xmmword ptr [rcx + rax + 32], xmm0
	movups	xmmword ptr [rcx + rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + rax + 64]
	movups	xmm1, xmmword ptr [rdx + rax + 80]
	movups	xmmword ptr [rcx + rax + 64], xmm0
	movups	xmmword ptr [rcx + rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + rax + 96]
	movupd	xmm1, xmmword ptr [rdx + rax + 112]
	movupd	xmmword ptr [rcx + rax + 96], xmm0
	movupd	xmmword ptr [rcx + rax + 112], xmm1
	sub	rax, -128
	add	rdi, 4
	jne	.LBB0_716
.LBB0_717:
	test	r8, r8
	je	.LBB0_720
# %bb.718:
	add	rax, 16
	neg	r8
.LBB0_719:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_719
.LBB0_720:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_721
.LBB0_725:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_726:                              # =>This Inner Loop Header: Depth=1
	pmovsxbq	xmm0, word ptr [rdx + rax]
	pmovsxbq	xmm1, word ptr [rdx + rax + 2]
	movdqu	xmmword ptr [rcx + 8*rax], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 16], xmm1
	pmovsxbq	xmm0, word ptr [rdx + rax + 4]
	pmovsxbq	xmm1, word ptr [rdx + rax + 6]
	movdqu	xmmword ptr [rcx + 8*rax + 32], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 48], xmm1
	pmovsxbq	xmm0, word ptr [rdx + rax + 8]
	pmovsxbq	xmm1, word ptr [rdx + rax + 10]
	movdqu	xmmword ptr [rcx + 8*rax + 64], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 80], xmm1
	pmovsxbq	xmm0, word ptr [rdx + rax + 12]
	pmovsxbq	xmm1, word ptr [rdx + rax + 14]
	movdqu	xmmword ptr [rcx + 8*rax + 96], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_726
.LBB0_727:
	test	r8, r8
	je	.LBB0_730
# %bb.728:
	lea	rdi, [rcx + 8*rax]
	add	rdi, 16
	lea	r10, [rax + rdx]
	add	r10, 2
	xor	eax, eax
.LBB0_729:                              # =>This Inner Loop Header: Depth=1
	pmovsxbq	xmm0, word ptr [r10 + 4*rax - 2]
	pmovsxbq	xmm1, word ptr [r10 + 4*rax]
	movdqu	xmmword ptr [rdi - 16], xmm0
	movdqu	xmmword ptr [rdi], xmm1
	add	rdi, 32
	add	rax, 1
	cmp	r8, rax
	jne	.LBB0_729
.LBB0_730:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_731
.LBB0_735:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_736:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 8*rax]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 16]
	movups	xmmword ptr [rcx + 8*rax], xmm0
	movups	xmmword ptr [rcx + 8*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 48]
	movups	xmmword ptr [rcx + 8*rax + 32], xmm0
	movups	xmmword ptr [rcx + 8*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 80]
	movups	xmmword ptr [rcx + 8*rax + 64], xmm0
	movups	xmmword ptr [rcx + 8*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 8*rax + 112]
	movupd	xmmword ptr [rcx + 8*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_736
.LBB0_737:
	test	r8, r8
	je	.LBB0_740
# %bb.738:
	lea	rax, [8*rax + 16]
	neg	r8
.LBB0_739:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_739
.LBB0_740:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_741
.LBB0_745:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_746:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 8*rax]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 16]
	movups	xmmword ptr [rcx + 8*rax], xmm0
	movups	xmmword ptr [rcx + 8*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 48]
	movups	xmmword ptr [rcx + 8*rax + 32], xmm0
	movups	xmmword ptr [rcx + 8*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 80]
	movups	xmmword ptr [rcx + 8*rax + 64], xmm0
	movups	xmmword ptr [rcx + 8*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 8*rax + 112]
	movupd	xmmword ptr [rcx + 8*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_746
.LBB0_747:
	test	r8, r8
	je	.LBB0_750
# %bb.748:
	lea	rax, [8*rax + 16]
	neg	r8
.LBB0_749:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_749
.LBB0_750:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_751
.LBB0_755:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_756:                              # =>This Inner Loop Header: Depth=1
	pmovzxbq	xmm0, word ptr [rdx + rax]      # xmm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	pmovzxbq	xmm1, word ptr [rdx + rax + 2]  # xmm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 16], xmm1
	pmovzxbq	xmm0, word ptr [rdx + rax + 4]  # xmm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	pmovzxbq	xmm1, word ptr [rdx + rax + 6]  # xmm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax + 32], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 48], xmm1
	pmovzxbq	xmm0, word ptr [rdx + rax + 8]  # xmm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	pmovzxbq	xmm1, word ptr [rdx + rax + 10] # xmm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax + 64], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 80], xmm1
	pmovzxbq	xmm0, word ptr [rdx + rax + 12] # xmm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	pmovzxbq	xmm1, word ptr [rdx + rax + 14] # xmm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	movdqu	xmmword ptr [rcx + 8*rax + 96], xmm0
	movdqu	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_756
.LBB0_757:
	test	r8, r8
	je	.LBB0_760
# %bb.758:
	lea	rdi, [rcx + 8*rax]
	add	rdi, 16
	lea	r10, [rax + rdx]
	add	r10, 2
	xor	eax, eax
.LBB0_759:                              # =>This Inner Loop Header: Depth=1
	pmovzxbq	xmm0, word ptr [r10 + 4*rax - 2] # xmm0 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	pmovzxbq	xmm1, word ptr [r10 + 4*rax]    # xmm1 = mem[0],zero,zero,zero,zero,zero,zero,zero,mem[1],zero,zero,zero,zero,zero,zero,zero
	movdqu	xmmword ptr [rdi - 16], xmm0
	movdqu	xmmword ptr [rdi], xmm1
	add	rdi, 32
	add	rax, 1
	cmp	r8, rax
	jne	.LBB0_759
.LBB0_760:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_761
.LBB0_775:
	xor	edi, edi
.LBB0_776:
	test	r8b, 1
	je	.LBB0_778
# %bb.777:
	pmovsxbw	xmm0, qword ptr [rdx + rdi]
	pmovsxbw	xmm1, qword ptr [rdx + rdi + 8]
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
.LBB0_778:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_779
.LBB0_783:
	xor	edi, edi
.LBB0_784:
	test	r8b, 1
	je	.LBB0_786
# %bb.785:
	pmovzxbw	xmm0, qword ptr [rdx + rdi]     # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	pmovzxbw	xmm1, qword ptr [rdx + rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero,mem[4],zero,mem[5],zero,mem[6],zero,mem[7],zero
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
	movdqu	xmmword ptr [rcx + 2*rdi + 16], xmm1
.LBB0_786:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_787
.LBB0_765:
	xor	edi, edi
.LBB0_766:
	test	r8b, 1
	je	.LBB0_768
# %bb.767:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
.LBB0_768:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_769:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_769
	jmp	.LBB0_992
.LBB0_770:
	xor	edi, edi
.LBB0_771:
	test	r8b, 1
	je	.LBB0_773
# %bb.772:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
	movupd	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_773:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_774:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_774
	jmp	.LBB0_992
.LBB0_860:
	xor	edi, edi
.LBB0_861:
	test	r8b, 1
	je	.LBB0_863
# %bb.862:
	pmovsxbd	xmm0, dword ptr [rdx + rdi]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 4]
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_863:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_864
.LBB0_791:
	xor	edi, edi
.LBB0_792:
	test	r8b, 1
	je	.LBB0_794
# %bb.793:
	movups	xmm1, xmmword ptr [rdx + 4*rdi]
	movups	xmm2, xmmword ptr [rdx + 4*rdi + 16]
	movaps	xmm3, xmmword ptr [rip + .LCPI0_3] # xmm3 = [2.14748365E+9,2.14748365E+9,2.14748365E+9,2.14748365E+9]
	movaps	xmm0, xmm1
	cmpltps	xmm0, xmm3
	cvttps2dq	xmm4, xmm1
	subps	xmm1, xmm3
	cvttps2dq	xmm1, xmm1
	movaps	xmm5, xmmword ptr [rip + .LCPI0_4] # xmm5 = [2147483648,2147483648,2147483648,2147483648]
	xorps	xmm1, xmm5
	blendvps	xmm1, xmm4, xmm0
	movaps	xmm0, xmm2
	cmpltps	xmm0, xmm3
	cvttps2dq	xmm4, xmm2
	subps	xmm2, xmm3
	cvttps2dq	xmm2, xmm2
	xorps	xmm2, xmm5
	blendvps	xmm2, xmm4, xmm0
	movups	xmmword ptr [rcx + 4*rdi], xmm1
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm2
.LBB0_794:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_795:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	rax, dword ptr [rdx + 4*rsi]
	mov	dword ptr [rcx + 4*rsi], eax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_795
	jmp	.LBB0_992
.LBB0_868:
	xor	edi, edi
.LBB0_869:
	test	r8b, 1
	je	.LBB0_871
# %bb.870:
	pmovzxbd	xmm0, dword ptr [rdx + rdi]     # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	pmovzxbd	xmm1, dword ptr [rdx + rdi + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	movdqu	xmmword ptr [rcx + 4*rdi], xmm0
	movdqu	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_871:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_872
.LBB0_796:
	xor	edi, edi
.LBB0_797:
	test	r8b, 1
	je	.LBB0_799
# %bb.798:
	cvtps2pd	xmm0, qword ptr [rdx + 4*rdi]
	cvtps2pd	xmm1, qword ptr [rdx + 4*rdi + 8]
	movupd	xmmword ptr [rcx + 8*rdi], xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm1
.LBB0_799:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_800:                              # =>This Inner Loop Header: Depth=1
	movss	xmm0, dword ptr [rdx + 4*rsi]   # xmm0 = mem[0],zero,zero,zero
	cvtss2sd	xmm0, xmm0
	movsd	qword ptr [rcx + 8*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_800
	jmp	.LBB0_992
.LBB0_801:
	xor	edi, edi
.LBB0_802:
	test	r8b, 1
	je	.LBB0_804
# %bb.803:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	pxor	xmm2, xmm2
	movdqa	xmm3, xmm0
	pblendw	xmm3, xmm2, 204                 # xmm3 = xmm3[0,1],xmm2[2,3],xmm3[4,5],xmm2[6,7]
	movdqa	xmm4, xmmword ptr [rip + .LCPI0_7] # xmm4 = [4841369599423283200,4841369599423283200]
	por	xmm3, xmm4
	psrlq	xmm0, 32
	movdqa	xmm5, xmmword ptr [rip + .LCPI0_8] # xmm5 = [4985484787499139072,4985484787499139072]
	por	xmm0, xmm5
	movapd	xmm6, xmmword ptr [rip + .LCPI0_9] # xmm6 = [1.9342813118337666E+25,1.9342813118337666E+25]
	subpd	xmm0, xmm6
	addpd	xmm0, xmm3
	pblendw	xmm2, xmm1, 51                  # xmm2 = xmm1[0,1],xmm2[2,3],xmm1[4,5],xmm2[6,7]
	por	xmm2, xmm4
	psrlq	xmm1, 32
	por	xmm1, xmm5
	subpd	xmm1, xmm6
	addpd	xmm1, xmm2
	movupd	xmmword ptr [rcx + 8*rdi], xmm0
	movupd	xmmword ptr [rcx + 8*rdi + 16], xmm1
.LBB0_804:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_805:
	movapd	xmm0, xmmword ptr [rip + .LCPI0_10] # xmm0 = [1127219200,1160773632,0,0]
	movapd	xmm1, xmmword ptr [rip + .LCPI0_11] # xmm1 = [4.503599627370496E+15,1.9342813113834067E+25]
.LBB0_806:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm2, qword ptr [rdx + 8*rsi]   # xmm2 = mem[0],zero
	unpcklps	xmm2, xmm0                      # xmm2 = xmm2[0],xmm0[0],xmm2[1],xmm0[1]
	subpd	xmm2, xmm1
	movapd	xmm3, xmm2
	unpckhpd	xmm3, xmm2                      # xmm3 = xmm3[1],xmm2[1]
	addsd	xmm3, xmm2
	movsd	qword ptr [rcx + 8*rsi], xmm3
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_806
	jmp	.LBB0_992
.LBB0_876:
	xor	edi, edi
.LBB0_877:
	test	r8b, 1
	je	.LBB0_879
# %bb.878:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_13] # xmm2 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
	pshufb	xmm0, xmm2
	pshufb	xmm1, xmm2
	movd	dword ptr [rcx + rdi], xmm0
	movd	dword ptr [rcx + rdi + 4], xmm1
.LBB0_879:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_880
.LBB0_884:
	xor	edi, edi
.LBB0_885:
	test	r8b, 1
	je	.LBB0_887
# %bb.886:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_5] # xmm2 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	pshufb	xmm0, xmm2
	pextrw	word ptr [rcx + rdi], xmm0, 0
	pshufb	xmm1, xmm2
	pextrw	word ptr [rcx + rdi + 2], xmm1, 0
.LBB0_887:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_888
.LBB0_892:
	xor	edi, edi
.LBB0_893:
	test	r8b, 1
	je	.LBB0_895
# %bb.894:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_17] # xmm2 = <0,2,4,6,8,10,12,14,u,u,u,u,u,u,u,u>
	pshufb	xmm0, xmm2
	pshufb	xmm1, xmm2
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + rdi], xmm0
.LBB0_895:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_896
.LBB0_900:
	xor	edi, edi
.LBB0_901:
	test	r8b, 1
	je	.LBB0_903
# %bb.902:
	movdqu	xmm0, xmmword ptr [rdx + 2*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 2*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_17] # xmm2 = <0,2,4,6,8,10,12,14,u,u,u,u,u,u,u,u>
	pshufb	xmm0, xmm2
	pshufb	xmm1, xmm2
	punpcklqdq	xmm0, xmm1              # xmm0 = xmm0[0],xmm1[0]
	movdqu	xmmword ptr [rcx + rdi], xmm0
.LBB0_903:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_904
.LBB0_908:
	xor	edi, edi
.LBB0_909:
	test	r8b, 1
	je	.LBB0_911
# %bb.910:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_5] # xmm2 = <0,8,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	pshufb	xmm0, xmm2
	pextrw	word ptr [rcx + rdi], xmm0, 0
	pshufb	xmm1, xmm2
	pextrw	word ptr [rcx + rdi + 2], xmm1, 0
.LBB0_911:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_912
.LBB0_916:
	xor	edi, edi
.LBB0_917:
	test	r8b, 1
	je	.LBB0_919
# %bb.918:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_13] # xmm2 = <0,4,8,12,u,u,u,u,u,u,u,u,u,u,u,u>
	pshufb	xmm0, xmm2
	pshufb	xmm1, xmm2
	movd	dword ptr [rcx + rdi], xmm0
	movd	dword ptr [rcx + rdi + 4], xmm1
.LBB0_919:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_920
.LBB0_807:
	xor	edi, edi
.LBB0_808:
	test	r8b, 1
	je	.LBB0_810
# %bb.809:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
.LBB0_810:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_811:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_811
	jmp	.LBB0_992
.LBB0_812:
	xor	edi, edi
.LBB0_813:
	test	r8b, 1
	je	.LBB0_815
# %bb.814:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvttpd2dq	xmm0, xmm0
	cvttpd2dq	xmm1, xmm1
	pshuflw	xmm0, xmm0, 232                 # xmm0 = xmm0[0,2,2,3,4,5,6,7]
	pshuflw	xmm1, xmm1, 232                 # xmm1 = xmm1[0,2,2,3,4,5,6,7]
	movd	dword ptr [rcx + 2*rdi], xmm0
	movd	dword ptr [rcx + 2*rdi + 4], xmm1
.LBB0_815:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_816:                              # =>This Inner Loop Header: Depth=1
	cvttsd2si	eax, qword ptr [rdx + 8*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_816
	jmp	.LBB0_992
.LBB0_817:
	xor	edi, edi
.LBB0_818:
	test	r8b, 1
	je	.LBB0_820
# %bb.819:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packusdw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
.LBB0_820:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_821:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_821
	jmp	.LBB0_992
.LBB0_822:
	xor	edi, edi
.LBB0_823:
	test	r8b, 1
	je	.LBB0_825
# %bb.824:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packssdw	xmm0, xmm1
	movdqu	xmmword ptr [rcx + 2*rdi], xmm0
.LBB0_825:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_826:                              # =>This Inner Loop Header: Depth=1
	cvttss2si	eax, dword ptr [rdx + 4*rsi]
	mov	word ptr [rcx + 2*rsi], ax
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_826
	jmp	.LBB0_992
.LBB0_827:
	xor	edi, edi
.LBB0_828:
	test	r8b, 1
	je	.LBB0_830
# %bb.829:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	cvtpd2ps	xmm0, xmm0
	cvtpd2ps	xmm1, xmm1
	unpcklpd	xmm0, xmm1                      # xmm0 = xmm0[0],xmm1[0]
	movupd	xmmword ptr [rcx + 4*rdi], xmm0
.LBB0_830:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_831:                              # =>This Inner Loop Header: Depth=1
	movsd	xmm0, qword ptr [rdx + 8*rsi]   # xmm0 = mem[0],zero
	cvtsd2ss	xmm0, xmm0
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_831
	jmp	.LBB0_992
.LBB0_832:
	xor	edi, edi
.LBB0_833:
	test	r8b, 1
	je	.LBB0_835
# %bb.834:
	movdqu	xmm0, xmmword ptr [rdx + 4*rdi]
	movdqu	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_14] # xmm2 = [1258291200,1258291200,1258291200,1258291200]
	movdqa	xmm3, xmm0
	pblendw	xmm3, xmm2, 170                 # xmm3 = xmm3[0],xmm2[1],xmm3[2],xmm2[3],xmm3[4],xmm2[5],xmm3[6],xmm2[7]
	psrld	xmm0, 16
	movdqa	xmm4, xmmword ptr [rip + .LCPI0_15] # xmm4 = [1392508928,1392508928,1392508928,1392508928]
	pblendw	xmm0, xmm4, 170                 # xmm0 = xmm0[0],xmm4[1],xmm0[2],xmm4[3],xmm0[4],xmm4[5],xmm0[6],xmm4[7]
	movaps	xmm5, xmmword ptr [rip + .LCPI0_16] # xmm5 = [5.49764202E+11,5.49764202E+11,5.49764202E+11,5.49764202E+11]
	subps	xmm0, xmm5
	addps	xmm0, xmm3
	pblendw	xmm2, xmm1, 85                  # xmm2 = xmm1[0],xmm2[1],xmm1[2],xmm2[3],xmm1[4],xmm2[5],xmm1[6],xmm2[7]
	psrld	xmm1, 16
	pblendw	xmm1, xmm4, 170                 # xmm1 = xmm1[0],xmm4[1],xmm1[2],xmm4[3],xmm1[4],xmm4[5],xmm1[6],xmm4[7]
	subps	xmm1, xmm5
	addps	xmm1, xmm2
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_835:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_836:                              # =>This Inner Loop Header: Depth=1
	mov	eax, dword ptr [rdx + 4*rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, rax
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_836
	jmp	.LBB0_992
.LBB0_837:
	xor	edi, edi
.LBB0_838:
	test	r8b, 1
	je	.LBB0_840
# %bb.839:
	movdqu	xmm0, xmmword ptr [rdx + 8*rdi]
	movdqa	xmm3, xmmword ptr [rip + .LCPI0_6] # xmm3 = [1,1]
	movdqa	xmm1, xmm0
	movdqa	xmm2, xmm0
	movdqa	xmm4, xmm0
	pand	xmm4, xmm3
	psrlq	xmm1, 1
	por	xmm1, xmm4
	blendvpd	xmm2, xmm1, xmm0
	pextrq	rax, xmm2, 1
	xorps	xmm4, xmm4
	cvtsi2ss	xmm4, rax
	movq	rax, xmm2
	xorps	xmm2, xmm2
	cvtsi2ss	xmm2, rax
	pxor	xmm5, xmm5
	pcmpgtq	xmm5, xmm0
	movdqu	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	insertps	xmm2, xmm4, 28                  # xmm2 = xmm2[0],xmm4[0],zero,zero
	movaps	xmm4, xmm2
	addps	xmm4, xmm2
	pxor	xmm6, xmm6
	pshufd	xmm0, xmm5, 237                 # xmm0 = xmm5[1,3,2,3]
	blendvps	xmm2, xmm4, xmm0
	pand	xmm3, xmm1
	movdqa	xmm4, xmm1
	psrlq	xmm4, 1
	por	xmm4, xmm3
	pcmpgtq	xmm6, xmm1
	movdqa	xmm0, xmm1
	blendvpd	xmm1, xmm4, xmm0
	pextrq	rax, xmm1, 1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, rax
	movq	rax, xmm1
	xorps	xmm1, xmm1
	cvtsi2ss	xmm1, rax
	insertps	xmm1, xmm0, 28                  # xmm1 = xmm1[0],xmm0[0],zero,zero
	movaps	xmm3, xmm1
	addps	xmm3, xmm1
	pshufd	xmm0, xmm6, 237                 # xmm0 = xmm6[1,3,2,3]
	blendvps	xmm1, xmm3, xmm0
	movlhps	xmm2, xmm1                      # xmm2 = xmm2[0],xmm1[0]
	movups	xmmword ptr [rcx + 4*rdi], xmm2
.LBB0_840:
	cmp	rsi, r9
	jne	.LBB0_843
	jmp	.LBB0_992
.LBB0_841:                              #   in Loop: Header=BB0_843 Depth=1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, rax
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	je	.LBB0_992
.LBB0_843:                              # =>This Inner Loop Header: Depth=1
	mov	rax, qword ptr [rdx + 8*rsi]
	test	rax, rax
	jns	.LBB0_841
# %bb.844:                              #   in Loop: Header=BB0_843 Depth=1
	mov	rdi, rax
	shr	rdi
	and	eax, 1
	or	rax, rdi
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, rax
	addss	xmm0, xmm0
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_843
	jmp	.LBB0_992
.LBB0_845:
	xor	edi, edi
.LBB0_846:
	test	r8b, 1
	je	.LBB0_848
# %bb.847:
	pmovzxwd	xmm0, qword ptr [rdx + 2*rdi]   # xmm0 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	pmovzxwd	xmm1, qword ptr [rdx + 2*rdi + 8] # xmm1 = mem[0],zero,mem[1],zero,mem[2],zero,mem[3],zero
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_848:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_849:                              # =>This Inner Loop Header: Depth=1
	movzx	eax, word ptr [rdx + 2*rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_849
	jmp	.LBB0_992
.LBB0_850:
	xor	edi, edi
.LBB0_851:
	test	r8b, 1
	je	.LBB0_853
# %bb.852:
	pmovsxwd	xmm0, qword ptr [rdx + 2*rdi]
	pmovsxwd	xmm1, qword ptr [rdx + 2*rdi + 8]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_853:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_854:                              # =>This Inner Loop Header: Depth=1
	movsx	eax, word ptr [rdx + 2*rsi]
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, eax
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_854
	jmp	.LBB0_992
.LBB0_855:
	xor	edi, edi
.LBB0_856:
	test	r8b, 1
	je	.LBB0_858
# %bb.857:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_858:
	cmp	rsi, r9
	je	.LBB0_992
.LBB0_859:                              # =>This Inner Loop Header: Depth=1
	xorps	xmm0, xmm0
	cvtsi2ss	xmm0, dword ptr [rdx + 4*rsi]
	movss	dword ptr [rcx + 4*rsi], xmm0
	add	rsi, 1
	cmp	r9, rsi
	jne	.LBB0_859
.LBB0_992:
	mov	rsp, rbp
	pop	rbp
	ret
.LBB0_924:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_925:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 8*rax]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 16]
	movups	xmmword ptr [rcx + 8*rax], xmm0
	movups	xmmword ptr [rcx + 8*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 48]
	movups	xmmword ptr [rcx + 8*rax + 32], xmm0
	movups	xmmword ptr [rcx + 8*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 8*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 8*rax + 80]
	movups	xmmword ptr [rcx + 8*rax + 64], xmm0
	movups	xmmword ptr [rcx + 8*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 8*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 8*rax + 112]
	movupd	xmmword ptr [rcx + 8*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 8*rax + 112], xmm1
	add	rax, 16
	add	rdi, 4
	jne	.LBB0_925
.LBB0_926:
	test	r8, r8
	je	.LBB0_929
# %bb.927:
	lea	rax, [8*rax + 16]
	neg	r8
.LBB0_928:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_928
.LBB0_929:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_930
.LBB0_934:
	and	rdi, -4
	neg	rdi
	xor	eax, eax
.LBB0_935:                              # =>This Inner Loop Header: Depth=1
	movups	xmm0, xmmword ptr [rdx + 4*rax]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 16]
	movups	xmmword ptr [rcx + 4*rax], xmm0
	movups	xmmword ptr [rcx + 4*rax + 16], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 32]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 48]
	movups	xmmword ptr [rcx + 4*rax + 32], xmm0
	movups	xmmword ptr [rcx + 4*rax + 48], xmm1
	movups	xmm0, xmmword ptr [rdx + 4*rax + 64]
	movups	xmm1, xmmword ptr [rdx + 4*rax + 80]
	movups	xmmword ptr [rcx + 4*rax + 64], xmm0
	movups	xmmword ptr [rcx + 4*rax + 80], xmm1
	movupd	xmm0, xmmword ptr [rdx + 4*rax + 96]
	movupd	xmm1, xmmword ptr [rdx + 4*rax + 112]
	movupd	xmmword ptr [rcx + 4*rax + 96], xmm0
	movupd	xmmword ptr [rcx + 4*rax + 112], xmm1
	add	rax, 32
	add	rdi, 4
	jne	.LBB0_935
.LBB0_936:
	test	r8, r8
	je	.LBB0_939
# %bb.937:
	lea	rax, [4*rax + 16]
	neg	r8
.LBB0_938:                              # =>This Inner Loop Header: Depth=1
	movupd	xmm0, xmmword ptr [rdx + rax - 16]
	movupd	xmm1, xmmword ptr [rdx + rax]
	movupd	xmmword ptr [rcx + rax - 16], xmm0
	movupd	xmmword ptr [rcx + rax], xmm1
	add	rax, 32
	inc	r8
	jne	.LBB0_938
.LBB0_939:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_940
.LBB0_944:
	xor	edi, edi
.LBB0_945:
	test	r8b, 1
	je	.LBB0_947
# %bb.946:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	cvttpd2dq	xmm0, xmm0
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_1] # xmm2 = <0,4,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	cvttpd2dq	xmm1, xmm1
	pshufb	xmm0, xmm2
	pextrw	word ptr [rcx + rdi], xmm0, 0
	pshufb	xmm1, xmm2
	pextrw	word ptr [rcx + rdi + 2], xmm1, 0
.LBB0_947:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_948
.LBB0_952:
	xor	edi, edi
.LBB0_953:
	test	r8b, 1
	je	.LBB0_955
# %bb.954:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	packssdw	xmm0, xmm0
	packsswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packssdw	xmm1, xmm1
	packsswb	xmm1, xmm1
	movd	dword ptr [rcx + rdi], xmm0
	movd	dword ptr [rcx + rdi + 4], xmm1
.LBB0_955:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_956
.LBB0_960:
	xor	edi, edi
.LBB0_961:
	test	r8b, 1
	je	.LBB0_963
# %bb.962:
	pmovsxbd	xmm0, dword ptr [rdx + rdi]
	pmovsxbd	xmm1, dword ptr [rdx + rdi + 4]
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_963:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_964
.LBB0_968:
	xor	edi, edi
.LBB0_969:
	test	r8b, 1
	je	.LBB0_971
# %bb.970:
	pmovzxbd	xmm0, dword ptr [rdx + rdi]     # xmm0 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	pmovzxbd	xmm1, dword ptr [rdx + rdi + 4] # xmm1 = mem[0],zero,zero,zero,mem[1],zero,zero,zero,mem[2],zero,zero,zero,mem[3],zero,zero,zero
	cvtdq2ps	xmm0, xmm0
	cvtdq2ps	xmm1, xmm1
	movups	xmmword ptr [rcx + 4*rdi], xmm0
	movups	xmmword ptr [rcx + 4*rdi + 16], xmm1
.LBB0_971:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_972
.LBB0_976:
	xor	edi, edi
.LBB0_977:
	test	r8b, 1
	je	.LBB0_979
# %bb.978:
	movupd	xmm0, xmmword ptr [rdx + 8*rdi]
	cvttpd2dq	xmm0, xmm0
	movupd	xmm1, xmmword ptr [rdx + 8*rdi + 16]
	movdqa	xmm2, xmmword ptr [rip + .LCPI0_1] # xmm2 = <0,4,u,u,u,u,u,u,u,u,u,u,u,u,u,u>
	cvttpd2dq	xmm1, xmm1
	pshufb	xmm0, xmm2
	pextrw	word ptr [rcx + rdi], xmm0, 0
	pshufb	xmm1, xmm2
	pextrw	word ptr [rcx + rdi + 2], xmm1, 0
.LBB0_979:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_980
.LBB0_984:
	xor	edi, edi
.LBB0_985:
	test	r8b, 1
	je	.LBB0_987
# %bb.986:
	movups	xmm0, xmmword ptr [rdx + 4*rdi]
	movups	xmm1, xmmword ptr [rdx + 4*rdi + 16]
	cvttps2dq	xmm0, xmm0
	packusdw	xmm0, xmm0
	packuswb	xmm0, xmm0
	cvttps2dq	xmm1, xmm1
	packusdw	xmm1, xmm1
	packuswb	xmm1, xmm1
	movd	dword ptr [rcx + rdi], xmm0
	movd	dword ptr [rcx + rdi + 4], xmm1
.LBB0_987:
	cmp	rsi, r9
	je	.LBB0_992
	jmp	.LBB0_988
.Lfunc_end0:
	.size	cast_type_numeric_sse4, .Lfunc_end0-cast_type_numeric_sse4
                                        # -- End function
	.ident	"clang version 11.1.0"
	.section	".note.GNU-stack","",@progbits
	.addrsig
