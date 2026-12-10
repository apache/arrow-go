	.intel_syntax noprefix
	.file	"fastlanes_avx2.c"
	.text
	.globl	unpack_block_avx2               # -- Begin function unpack_block_avx2
	.p2align	4
	.type	unpack_block_avx2,@function
unpack_block_avx2:                      # @unpack_block_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
	vmovd	xmm0, ecx
	vpbroadcastd	ymm0, xmm0
	vmovd	xmm1, edx
	vpbroadcastd	ymm1, xmm1
	xor	eax, eax
	xor	ecx, ecx
	.p2align	4
.LBB0_1:                                # =>This Inner Loop Header: Depth=1
	mov	r9d, eax
	and	r9d, 28
	mov	r10d, ecx
	shr	r10d, 2
	and	r10d, 2
	mov	edx, ecx
	shr	edx, 4
	or	edx, r10d
	add	edx, r9d
	shl	edx, 5
	movsxd	r9, dword ptr [r8 + 4*rax]
	vmovdqu	ymm2, ymmword ptr [rdi + r9]
	xor	r9d, r9d
	sub	r9d, dword ptr [r8 + 4*rax + 8]
	vmovd	xmm3, r9d
	vpbroadcastd	ymm3, xmm3
	vpsrlvd	ymm2, ymm2, ymm3
	movsxd	r9, dword ptr [r8 + 4*rax + 4]
	vpbroadcastd	ymm3, dword ptr [r8 + 4*rax + 12]
	vmovdqu	ymm4, ymmword ptr [rdi + r9]
	vpsllvd	ymm3, ymm4, ymm3
	vpor	ymm2, ymm3, ymm2
	vpand	ymm2, ymm2, ymm0
	vpaddd	ymm2, ymm2, ymm1
	vmovdqu	ymmword ptr [rsi + 4*rdx], ymm2
	movsxd	r9, dword ptr [r8 + 4*rax]
	vmovdqu	ymm2, ymmword ptr [rdi + r9 + 32]
	xor	r9d, r9d
	sub	r9d, dword ptr [r8 + 4*rax + 8]
	vmovd	xmm3, r9d
	vpbroadcastd	ymm3, xmm3
	vpsrlvd	ymm2, ymm2, ymm3
	movsxd	r9, dword ptr [r8 + 4*rax + 4]
	vmovdqu	ymm3, ymmword ptr [rdi + r9 + 32]
	vpbroadcastd	ymm4, dword ptr [r8 + 4*rax + 12]
	vpsllvd	ymm3, ymm3, ymm4
	vpor	ymm2, ymm3, ymm2
	vpand	ymm2, ymm2, ymm0
	vpaddd	ymm2, ymm2, ymm1
	vmovdqu	ymmword ptr [rsi + 4*rdx + 32], ymm2
	movsxd	r9, dword ptr [r8 + 4*rax]
	vmovdqu	ymm2, ymmword ptr [rdi + r9 + 64]
	xor	r9d, r9d
	sub	r9d, dword ptr [r8 + 4*rax + 8]
	vmovd	xmm3, r9d
	vpbroadcastd	ymm3, xmm3
	vpsrlvd	ymm2, ymm2, ymm3
	movsxd	r9, dword ptr [r8 + 4*rax + 4]
	vmovdqu	ymm3, ymmword ptr [rdi + r9 + 64]
	vpbroadcastd	ymm4, dword ptr [r8 + 4*rax + 12]
	vpsllvd	ymm3, ymm3, ymm4
	vpor	ymm2, ymm3, ymm2
	vpand	ymm2, ymm2, ymm0
	vpaddd	ymm2, ymm2, ymm1
	vmovdqu	ymmword ptr [rsi + 4*rdx + 64], ymm2
	movsxd	r9, dword ptr [r8 + 4*rax]
	xor	r10d, r10d
	sub	r10d, dword ptr [r8 + 4*rax + 8]
	vmovdqu	ymm2, ymmword ptr [rdi + r9 + 96]
	vmovd	xmm3, r10d
	vpbroadcastd	ymm3, xmm3
	vpsrlvd	ymm2, ymm2, ymm3
	movsxd	r9, dword ptr [r8 + 4*rax + 4]
	vmovdqu	ymm3, ymmword ptr [rdi + r9 + 96]
	vpbroadcastd	ymm4, dword ptr [r8 + 4*rax + 12]
	vpsllvd	ymm3, ymm3, ymm4
	vpor	ymm2, ymm3, ymm2
	vpand	ymm2, ymm2, ymm0
	vpaddd	ymm2, ymm2, ymm1
	vmovdqu	ymmword ptr [rsi + 4*rdx + 96], ymm2
	inc	ecx
	add	rax, 4
	cmp	eax, 128
	jne	.LBB0_1
# %bb.2:
	mov	rsp, rbp
	pop	rbp
	vzeroupper
	ret
.Lfunc_end0:
	.size	unpack_block_avx2, .Lfunc_end0-unpack_block_avx2
                                        # -- End function
	.globl	prefix_sum_and_untranspose_avx2 # -- Begin function prefix_sum_and_untranspose_avx2
	.p2align	4
	.type	prefix_sum_and_untranspose_avx2,@function
prefix_sum_and_untranspose_avx2:        # @prefix_sum_and_untranspose_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	and	rsp, -8
	xor	eax, eax
	xor	ecx, ecx
	.p2align	4
.LBB1_1:                                # =>This Inner Loop Header: Depth=1
	mov	r8d, eax
	and	r8d, 512
	mov	r9d, ecx
	shr	r9b, 2
	lea	r10d, [4*rcx]
	and	r10b, 64
	or	r10b, r9b
	and	r10b, 80
	add	r10b, r10b
	lea	r9d, [rcx + rcx]
	and	r9b, 64
	or	r9b, r10b
	movzx	r9d, r9b
	add	r9, rdx
	vmovdqu	ymm0, ymmword ptr [rdi + 4*rcx]
	vpaddd	ymm1, ymm0, ymmword ptr [rsi + 4*rcx]
	vpaddd	ymm2, ymm1, ymmword ptr [rdi + 4*rcx + 512]
	vpaddd	ymm3, ymm2, ymmword ptr [rdi + 4*rcx + 1024]
	vpaddd	ymm4, ymm3, ymmword ptr [rdi + 4*rcx + 1536]
	vpaddd	ymm5, ymm4, ymmword ptr [rdi + 4*rcx + 2048]
	vpaddd	ymm6, ymm5, ymmword ptr [rdi + 4*rcx + 2560]
	vpaddd	ymm7, ymm6, ymmword ptr [rdi + 4*rcx + 3072]
	vpaddd	ymm0, ymm7, ymmword ptr [rdi + 4*rcx + 3584]
	vpunpckldq	ymm8, ymm1, ymm2        # ymm8 = ymm1[0],ymm2[0],ymm1[1],ymm2[1],ymm1[4],ymm2[4],ymm1[5],ymm2[5]
	vpunpckhdq	ymm1, ymm1, ymm2        # ymm1 = ymm1[2],ymm2[2],ymm1[3],ymm2[3],ymm1[6],ymm2[6],ymm1[7],ymm2[7]
	vpunpckldq	ymm2, ymm3, ymm4        # ymm2 = ymm3[0],ymm4[0],ymm3[1],ymm4[1],ymm3[4],ymm4[4],ymm3[5],ymm4[5]
	vpunpckhdq	ymm3, ymm3, ymm4        # ymm3 = ymm3[2],ymm4[2],ymm3[3],ymm4[3],ymm3[6],ymm4[6],ymm3[7],ymm4[7]
	vpunpckldq	ymm4, ymm5, ymm6        # ymm4 = ymm5[0],ymm6[0],ymm5[1],ymm6[1],ymm5[4],ymm6[4],ymm5[5],ymm6[5]
	vpunpckhdq	ymm5, ymm5, ymm6        # ymm5 = ymm5[2],ymm6[2],ymm5[3],ymm6[3],ymm5[6],ymm6[6],ymm5[7],ymm6[7]
	vpunpckldq	ymm6, ymm7, ymm0        # ymm6 = ymm7[0],ymm0[0],ymm7[1],ymm0[1],ymm7[4],ymm0[4],ymm7[5],ymm0[5]
	vpunpckhdq	ymm7, ymm7, ymm0        # ymm7 = ymm7[2],ymm0[2],ymm7[3],ymm0[3],ymm7[6],ymm0[6],ymm7[7],ymm0[7]
	vpunpcklqdq	ymm9, ymm8, ymm2        # ymm9 = ymm8[0],ymm2[0],ymm8[2],ymm2[2]
	vpunpckhqdq	ymm2, ymm8, ymm2        # ymm2 = ymm8[1],ymm2[1],ymm8[3],ymm2[3]
	vpunpcklqdq	ymm8, ymm1, ymm3        # ymm8 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpunpckhqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[1],ymm3[1],ymm1[3],ymm3[3]
	vpunpcklqdq	ymm3, ymm4, ymm6        # ymm3 = ymm4[0],ymm6[0],ymm4[2],ymm6[2]
	vpunpckhqdq	ymm4, ymm4, ymm6        # ymm4 = ymm4[1],ymm6[1],ymm4[3],ymm6[3]
	vpunpcklqdq	ymm6, ymm5, ymm7        # ymm6 = ymm5[0],ymm7[0],ymm5[2],ymm7[2]
	vpunpckhqdq	ymm5, ymm5, ymm7        # ymm5 = ymm5[1],ymm7[1],ymm5[3],ymm7[3]
	vinserti128	ymm7, ymm9, xmm3, 1
	vmovdqu	ymmword ptr [r9 + 4*r8], ymm7
	vinserti128	ymm7, ymm2, xmm4, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 256], ymm7
	vinserti128	ymm7, ymm8, xmm6, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 512], ymm7
	vinserti128	ymm7, ymm1, xmm5, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 768], ymm7
	vperm2i128	ymm3, ymm9, ymm3, 49    # ymm3 = ymm9[2,3],ymm3[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1024], ymm3
	vperm2i128	ymm2, ymm2, ymm4, 49    # ymm2 = ymm2[2,3],ymm4[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1280], ymm2
	vperm2i128	ymm2, ymm8, ymm6, 49    # ymm2 = ymm8[2,3],ymm6[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1536], ymm2
	vperm2i128	ymm1, ymm1, ymm5, 49    # ymm1 = ymm1[2,3],ymm5[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1792], ymm1
	vpaddd	ymm1, ymm0, ymmword ptr [rdi + 4*rcx + 256]
	vpaddd	ymm2, ymm1, ymmword ptr [rdi + 4*rcx + 768]
	vpaddd	ymm3, ymm2, ymmword ptr [rdi + 4*rcx + 1280]
	vpaddd	ymm4, ymm3, ymmword ptr [rdi + 4*rcx + 1792]
	vpaddd	ymm5, ymm4, ymmword ptr [rdi + 4*rcx + 2304]
	vpaddd	ymm6, ymm5, ymmword ptr [rdi + 4*rcx + 2816]
	vpaddd	ymm7, ymm6, ymmword ptr [rdi + 4*rcx + 3328]
	vpaddd	ymm0, ymm7, ymmword ptr [rdi + 4*rcx + 3840]
	vpunpckldq	ymm8, ymm1, ymm2        # ymm8 = ymm1[0],ymm2[0],ymm1[1],ymm2[1],ymm1[4],ymm2[4],ymm1[5],ymm2[5]
	vpunpckhdq	ymm1, ymm1, ymm2        # ymm1 = ymm1[2],ymm2[2],ymm1[3],ymm2[3],ymm1[6],ymm2[6],ymm1[7],ymm2[7]
	vpunpckldq	ymm2, ymm3, ymm4        # ymm2 = ymm3[0],ymm4[0],ymm3[1],ymm4[1],ymm3[4],ymm4[4],ymm3[5],ymm4[5]
	vpunpckhdq	ymm3, ymm3, ymm4        # ymm3 = ymm3[2],ymm4[2],ymm3[3],ymm4[3],ymm3[6],ymm4[6],ymm3[7],ymm4[7]
	vpunpckldq	ymm4, ymm5, ymm6        # ymm4 = ymm5[0],ymm6[0],ymm5[1],ymm6[1],ymm5[4],ymm6[4],ymm5[5],ymm6[5]
	vpunpckhdq	ymm5, ymm5, ymm6        # ymm5 = ymm5[2],ymm6[2],ymm5[3],ymm6[3],ymm5[6],ymm6[6],ymm5[7],ymm6[7]
	vpunpckldq	ymm6, ymm7, ymm0        # ymm6 = ymm7[0],ymm0[0],ymm7[1],ymm0[1],ymm7[4],ymm0[4],ymm7[5],ymm0[5]
	vpunpckhdq	ymm7, ymm7, ymm0        # ymm7 = ymm7[2],ymm0[2],ymm7[3],ymm0[3],ymm7[6],ymm0[6],ymm7[7],ymm0[7]
	vpunpcklqdq	ymm9, ymm8, ymm2        # ymm9 = ymm8[0],ymm2[0],ymm8[2],ymm2[2]
	vpunpckhqdq	ymm2, ymm8, ymm2        # ymm2 = ymm8[1],ymm2[1],ymm8[3],ymm2[3]
	vpunpcklqdq	ymm8, ymm1, ymm3        # ymm8 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpunpckhqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[1],ymm3[1],ymm1[3],ymm3[3]
	vpunpcklqdq	ymm3, ymm4, ymm6        # ymm3 = ymm4[0],ymm6[0],ymm4[2],ymm6[2]
	vpunpckhqdq	ymm4, ymm4, ymm6        # ymm4 = ymm4[1],ymm6[1],ymm4[3],ymm6[3]
	vpunpcklqdq	ymm6, ymm5, ymm7        # ymm6 = ymm5[0],ymm7[0],ymm5[2],ymm7[2]
	vpunpckhqdq	ymm5, ymm5, ymm7        # ymm5 = ymm5[1],ymm7[1],ymm5[3],ymm7[3]
	vinserti128	ymm7, ymm9, xmm3, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 32], ymm7
	vinserti128	ymm7, ymm2, xmm4, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 288], ymm7
	vinserti128	ymm7, ymm8, xmm6, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 544], ymm7
	vinserti128	ymm7, ymm1, xmm5, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 800], ymm7
	vperm2i128	ymm3, ymm9, ymm3, 49    # ymm3 = ymm9[2,3],ymm3[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1056], ymm3
	vperm2i128	ymm2, ymm2, ymm4, 49    # ymm2 = ymm2[2,3],ymm4[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1312], ymm2
	vperm2i128	ymm2, ymm8, ymm6, 49    # ymm2 = ymm8[2,3],ymm6[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1568], ymm2
	vperm2i128	ymm1, ymm1, ymm5, 49    # ymm1 = ymm1[2,3],ymm5[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1824], ymm1
	vpaddd	ymm1, ymm0, ymmword ptr [rdi + 4*rcx + 128]
	vpaddd	ymm2, ymm1, ymmword ptr [rdi + 4*rcx + 640]
	vpaddd	ymm3, ymm2, ymmword ptr [rdi + 4*rcx + 1152]
	vpaddd	ymm4, ymm3, ymmword ptr [rdi + 4*rcx + 1664]
	vpaddd	ymm5, ymm4, ymmword ptr [rdi + 4*rcx + 2176]
	vpaddd	ymm6, ymm5, ymmword ptr [rdi + 4*rcx + 2688]
	vpaddd	ymm7, ymm6, ymmword ptr [rdi + 4*rcx + 3200]
	vpaddd	ymm0, ymm7, ymmword ptr [rdi + 4*rcx + 3712]
	vpunpckldq	ymm8, ymm1, ymm2        # ymm8 = ymm1[0],ymm2[0],ymm1[1],ymm2[1],ymm1[4],ymm2[4],ymm1[5],ymm2[5]
	vpunpckhdq	ymm1, ymm1, ymm2        # ymm1 = ymm1[2],ymm2[2],ymm1[3],ymm2[3],ymm1[6],ymm2[6],ymm1[7],ymm2[7]
	vpunpckldq	ymm2, ymm3, ymm4        # ymm2 = ymm3[0],ymm4[0],ymm3[1],ymm4[1],ymm3[4],ymm4[4],ymm3[5],ymm4[5]
	vpunpckhdq	ymm3, ymm3, ymm4        # ymm3 = ymm3[2],ymm4[2],ymm3[3],ymm4[3],ymm3[6],ymm4[6],ymm3[7],ymm4[7]
	vpunpckldq	ymm4, ymm5, ymm6        # ymm4 = ymm5[0],ymm6[0],ymm5[1],ymm6[1],ymm5[4],ymm6[4],ymm5[5],ymm6[5]
	vpunpckhdq	ymm5, ymm5, ymm6        # ymm5 = ymm5[2],ymm6[2],ymm5[3],ymm6[3],ymm5[6],ymm6[6],ymm5[7],ymm6[7]
	vpunpckldq	ymm6, ymm7, ymm0        # ymm6 = ymm7[0],ymm0[0],ymm7[1],ymm0[1],ymm7[4],ymm0[4],ymm7[5],ymm0[5]
	vpunpckhdq	ymm7, ymm7, ymm0        # ymm7 = ymm7[2],ymm0[2],ymm7[3],ymm0[3],ymm7[6],ymm0[6],ymm7[7],ymm0[7]
	vpunpcklqdq	ymm9, ymm8, ymm2        # ymm9 = ymm8[0],ymm2[0],ymm8[2],ymm2[2]
	vpunpckhqdq	ymm2, ymm8, ymm2        # ymm2 = ymm8[1],ymm2[1],ymm8[3],ymm2[3]
	vpunpcklqdq	ymm8, ymm1, ymm3        # ymm8 = ymm1[0],ymm3[0],ymm1[2],ymm3[2]
	vpunpckhqdq	ymm1, ymm1, ymm3        # ymm1 = ymm1[1],ymm3[1],ymm1[3],ymm3[3]
	vpunpcklqdq	ymm3, ymm4, ymm6        # ymm3 = ymm4[0],ymm6[0],ymm4[2],ymm6[2]
	vpunpckhqdq	ymm4, ymm4, ymm6        # ymm4 = ymm4[1],ymm6[1],ymm4[3],ymm6[3]
	vpunpcklqdq	ymm6, ymm5, ymm7        # ymm6 = ymm5[0],ymm7[0],ymm5[2],ymm7[2]
	vpunpckhqdq	ymm5, ymm5, ymm7        # ymm5 = ymm5[1],ymm7[1],ymm5[3],ymm7[3]
	vinserti128	ymm7, ymm9, xmm3, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 64], ymm7
	vinserti128	ymm7, ymm2, xmm4, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 320], ymm7
	vinserti128	ymm7, ymm8, xmm6, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 576], ymm7
	vinserti128	ymm7, ymm1, xmm5, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 832], ymm7
	vperm2i128	ymm3, ymm9, ymm3, 49    # ymm3 = ymm9[2,3],ymm3[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1088], ymm3
	vperm2i128	ymm2, ymm2, ymm4, 49    # ymm2 = ymm2[2,3],ymm4[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1344], ymm2
	vperm2i128	ymm2, ymm8, ymm6, 49    # ymm2 = ymm8[2,3],ymm6[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1600], ymm2
	vperm2i128	ymm1, ymm1, ymm5, 49    # ymm1 = ymm1[2,3],ymm5[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1856], ymm1
	vpaddd	ymm0, ymm0, ymmword ptr [rdi + 4*rcx + 384]
	vpaddd	ymm1, ymm0, ymmword ptr [rdi + 4*rcx + 896]
	vpaddd	ymm2, ymm1, ymmword ptr [rdi + 4*rcx + 1408]
	vpaddd	ymm3, ymm2, ymmword ptr [rdi + 4*rcx + 1920]
	vpaddd	ymm4, ymm3, ymmword ptr [rdi + 4*rcx + 2432]
	vpaddd	ymm5, ymm4, ymmword ptr [rdi + 4*rcx + 2944]
	vpaddd	ymm6, ymm5, ymmword ptr [rdi + 4*rcx + 3456]
	vpaddd	ymm7, ymm6, ymmword ptr [rdi + 4*rcx + 3968]
	vpunpckldq	ymm8, ymm0, ymm1        # ymm8 = ymm0[0],ymm1[0],ymm0[1],ymm1[1],ymm0[4],ymm1[4],ymm0[5],ymm1[5]
	vpunpckhdq	ymm0, ymm0, ymm1        # ymm0 = ymm0[2],ymm1[2],ymm0[3],ymm1[3],ymm0[6],ymm1[6],ymm0[7],ymm1[7]
	vpunpckldq	ymm1, ymm2, ymm3        # ymm1 = ymm2[0],ymm3[0],ymm2[1],ymm3[1],ymm2[4],ymm3[4],ymm2[5],ymm3[5]
	vpunpckhdq	ymm2, ymm2, ymm3        # ymm2 = ymm2[2],ymm3[2],ymm2[3],ymm3[3],ymm2[6],ymm3[6],ymm2[7],ymm3[7]
	vpunpckldq	ymm3, ymm4, ymm5        # ymm3 = ymm4[0],ymm5[0],ymm4[1],ymm5[1],ymm4[4],ymm5[4],ymm4[5],ymm5[5]
	vpunpckhdq	ymm4, ymm4, ymm5        # ymm4 = ymm4[2],ymm5[2],ymm4[3],ymm5[3],ymm4[6],ymm5[6],ymm4[7],ymm5[7]
	vpunpckldq	ymm5, ymm6, ymm7        # ymm5 = ymm6[0],ymm7[0],ymm6[1],ymm7[1],ymm6[4],ymm7[4],ymm6[5],ymm7[5]
	vpunpckhdq	ymm6, ymm6, ymm7        # ymm6 = ymm6[2],ymm7[2],ymm6[3],ymm7[3],ymm6[6],ymm7[6],ymm6[7],ymm7[7]
	vpunpcklqdq	ymm7, ymm8, ymm1        # ymm7 = ymm8[0],ymm1[0],ymm8[2],ymm1[2]
	vpunpckhqdq	ymm1, ymm8, ymm1        # ymm1 = ymm8[1],ymm1[1],ymm8[3],ymm1[3]
	vpunpcklqdq	ymm8, ymm0, ymm2        # ymm8 = ymm0[0],ymm2[0],ymm0[2],ymm2[2]
	vpunpckhqdq	ymm0, ymm0, ymm2        # ymm0 = ymm0[1],ymm2[1],ymm0[3],ymm2[3]
	vpunpcklqdq	ymm2, ymm3, ymm5        # ymm2 = ymm3[0],ymm5[0],ymm3[2],ymm5[2]
	vpunpckhqdq	ymm3, ymm3, ymm5        # ymm3 = ymm3[1],ymm5[1],ymm3[3],ymm5[3]
	vpunpcklqdq	ymm5, ymm4, ymm6        # ymm5 = ymm4[0],ymm6[0],ymm4[2],ymm6[2]
	vpunpckhqdq	ymm4, ymm4, ymm6        # ymm4 = ymm4[1],ymm6[1],ymm4[3],ymm6[3]
	vinserti128	ymm6, ymm7, xmm2, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 96], ymm6
	vinserti128	ymm6, ymm1, xmm3, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 352], ymm6
	vinserti128	ymm6, ymm8, xmm5, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 608], ymm6
	vinserti128	ymm6, ymm0, xmm4, 1
	vmovdqu	ymmword ptr [r9 + 4*r8 + 864], ymm6
	vperm2i128	ymm2, ymm7, ymm2, 49    # ymm2 = ymm7[2,3],ymm2[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1120], ymm2
	vperm2i128	ymm1, ymm1, ymm3, 49    # ymm1 = ymm1[2,3],ymm3[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1376], ymm1
	vperm2i128	ymm1, ymm8, ymm5, 49    # ymm1 = ymm8[2,3],ymm5[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1632], ymm1
	vperm2i128	ymm0, ymm0, ymm4, 49    # ymm0 = ymm0[2,3],ymm4[2,3]
	vmovdqu	ymmword ptr [r9 + 4*r8 + 1888], ymm0
	add	rax, 512
	cmp	rcx, 24
	lea	rcx, [rcx + 8]
	jb	.LBB1_1
# %bb.2:
	mov	rsp, rbp
	pop	rbp
	vzeroupper
	ret
.Lfunc_end1:
	.size	prefix_sum_and_untranspose_avx2, .Lfunc_end1-prefix_sum_and_untranspose_avx2
                                        # -- End function
	.globl	fused_decode_avx2               # -- Begin function fused_decode_avx2
	.p2align	4
	.type	fused_decode_avx2,@function
fused_decode_avx2:                      # @fused_decode_avx2
# %bb.0:
	push	rbp
	mov	rbp, rsp
	push	r14
	push	rbx
	and	rsp, -8
	vmovd	xmm0, r8d
	vpbroadcastd	ymm0, xmm0
	vmovd	xmm1, ecx
	vpbroadcastd	ymm1, xmm1
	add	rsi, 1792
	xor	eax, eax
	xor	ecx, ecx
	.p2align	4
.LBB2_1:                                # =>This Loop Header: Depth=1
                                        #     Child Loop BB2_2 Depth 2
	movzx	r11d, al
	and	r11d, 1
	shl	r11d, 11
	vmovdqu	ymm3, ymmword ptr [rdx + 4*rcx]
	lea	r8, [rdi + 4*rcx]
	mov	r10d, ecx
	shr	r10b, 2
	lea	ebx, [4*rcx]
	and	bl, 64
	or	bl, r10b
	and	bl, 80
	add	bl, bl
	lea	r10d, [rcx + rcx]
	and	r10b, 64
	or	r10b, bl
	movzx	r10d, r10b
	or	r10d, r11d
	add	r10, rsi
	mov	r11, -8
	mov	rbx, r9
	.p2align	4
.LBB2_2:                                #   Parent Loop BB2_1 Depth=1
                                        # =>  This Inner Loop Header: Depth=2
	movsxd	r14, dword ptr [rbx]
	vmovdqu	ymm2, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 8]
	vmovd	xmm4, r14d
	vpbroadcastd	ymm4, xmm4
	vpsrlvd	ymm2, ymm2, ymm4
	movsxd	r14, dword ptr [rbx + 4]
	vpbroadcastd	ymm4, dword ptr [rbx + 12]
	vmovdqu	ymm5, ymmword ptr [r8 + r14]
	vpsllvd	ymm4, ymm5, ymm4
	vpor	ymm2, ymm4, ymm2
	vpand	ymm2, ymm2, ymm0
	vpaddd	ymm3, ymm3, ymm1
	vpaddd	ymm2, ymm3, ymm2
	movsxd	r14, dword ptr [rbx + 16]
	vmovdqu	ymm3, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 24]
	vmovd	xmm4, r14d
	vpbroadcastd	ymm4, xmm4
	vpsrlvd	ymm3, ymm3, ymm4
	movsxd	r14, dword ptr [rbx + 20]
	vmovdqu	ymm4, ymmword ptr [r8 + r14]
	vpbroadcastd	ymm5, dword ptr [rbx + 28]
	vpsllvd	ymm4, ymm4, ymm5
	vpor	ymm3, ymm4, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	vpaddd	ymm4, ymm2, ymm3
	movsxd	r14, dword ptr [rbx + 32]
	vmovdqu	ymm3, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 40]
	vmovd	xmm5, r14d
	vpbroadcastd	ymm5, xmm5
	vpsrlvd	ymm3, ymm3, ymm5
	movsxd	r14, dword ptr [rbx + 36]
	vmovdqu	ymm5, ymmword ptr [r8 + r14]
	vpbroadcastd	ymm6, dword ptr [rbx + 44]
	vpsllvd	ymm5, ymm5, ymm6
	vpor	ymm3, ymm5, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	movsxd	r14, dword ptr [rbx + 48]
	vmovdqu	ymm6, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 56]
	vpaddd	ymm5, ymm4, ymm3
	vmovd	xmm3, r14d
	vpbroadcastd	ymm3, xmm3
	vpsrlvd	ymm3, ymm6, ymm3
	movsxd	r14, dword ptr [rbx + 52]
	vmovdqu	ymm6, ymmword ptr [r8 + r14]
	vpbroadcastd	ymm7, dword ptr [rbx + 60]
	vpsllvd	ymm6, ymm6, ymm7
	vpor	ymm3, ymm6, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	vpaddd	ymm6, ymm5, ymm3
	movsxd	r14, dword ptr [rbx + 64]
	vmovdqu	ymm3, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 72]
	vmovd	xmm7, r14d
	vpbroadcastd	ymm7, xmm7
	vpsrlvd	ymm3, ymm3, ymm7
	movsxd	r14, dword ptr [rbx + 68]
	vpbroadcastd	ymm7, dword ptr [rbx + 76]
	vmovdqu	ymm8, ymmword ptr [r8 + r14]
	vpsllvd	ymm7, ymm8, ymm7
	vpor	ymm3, ymm7, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	vpaddd	ymm7, ymm6, ymm3
	movsxd	r14, dword ptr [rbx + 80]
	vmovdqu	ymm3, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 88]
	vmovd	xmm8, r14d
	vpbroadcastd	ymm8, xmm8
	vpsrlvd	ymm3, ymm3, ymm8
	movsxd	r14, dword ptr [rbx + 84]
	vmovdqu	ymm8, ymmword ptr [r8 + r14]
	vpbroadcastd	ymm9, dword ptr [rbx + 92]
	vpsllvd	ymm8, ymm8, ymm9
	vpor	ymm3, ymm8, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	vpaddd	ymm8, ymm7, ymm3
	movsxd	r14, dword ptr [rbx + 96]
	vmovdqu	ymm3, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 104]
	vmovd	xmm9, r14d
	vpbroadcastd	ymm9, xmm9
	vpsrlvd	ymm3, ymm3, ymm9
	movsxd	r14, dword ptr [rbx + 100]
	vmovdqu	ymm9, ymmword ptr [r8 + r14]
	vpbroadcastd	ymm10, dword ptr [rbx + 108]
	vpsllvd	ymm9, ymm9, ymm10
	vpor	ymm3, ymm9, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	movsxd	r14, dword ptr [rbx + 112]
	vmovdqu	ymm9, ymmword ptr [r8 + r14]
	xor	r14d, r14d
	sub	r14d, dword ptr [rbx + 120]
	vpaddd	ymm10, ymm8, ymm3
	vmovd	xmm3, r14d
	vpbroadcastd	ymm3, xmm3
	vpsrlvd	ymm3, ymm9, ymm3
	movsxd	r14, dword ptr [rbx + 116]
	vmovdqu	ymm9, ymmword ptr [r8 + r14]
	vpbroadcastd	ymm11, dword ptr [rbx + 124]
	vpsllvd	ymm9, ymm9, ymm11
	vpor	ymm3, ymm9, ymm3
	vpand	ymm3, ymm3, ymm0
	vpaddd	ymm3, ymm1, ymm3
	vpaddd	ymm3, ymm10, ymm3
	vpunpckldq	ymm9, ymm2, ymm4        # ymm9 = ymm2[0],ymm4[0],ymm2[1],ymm4[1],ymm2[4],ymm4[4],ymm2[5],ymm4[5]
	vpunpckhdq	ymm2, ymm2, ymm4        # ymm2 = ymm2[2],ymm4[2],ymm2[3],ymm4[3],ymm2[6],ymm4[6],ymm2[7],ymm4[7]
	vpunpckldq	ymm4, ymm5, ymm6        # ymm4 = ymm5[0],ymm6[0],ymm5[1],ymm6[1],ymm5[4],ymm6[4],ymm5[5],ymm6[5]
	vpunpckhdq	ymm5, ymm5, ymm6        # ymm5 = ymm5[2],ymm6[2],ymm5[3],ymm6[3],ymm5[6],ymm6[6],ymm5[7],ymm6[7]
	vpunpckldq	ymm6, ymm7, ymm8        # ymm6 = ymm7[0],ymm8[0],ymm7[1],ymm8[1],ymm7[4],ymm8[4],ymm7[5],ymm8[5]
	vpunpckhdq	ymm7, ymm7, ymm8        # ymm7 = ymm7[2],ymm8[2],ymm7[3],ymm8[3],ymm7[6],ymm8[6],ymm7[7],ymm8[7]
	vpunpckldq	ymm8, ymm10, ymm3       # ymm8 = ymm10[0],ymm3[0],ymm10[1],ymm3[1],ymm10[4],ymm3[4],ymm10[5],ymm3[5]
	vpunpckhdq	ymm10, ymm10, ymm3      # ymm10 = ymm10[2],ymm3[2],ymm10[3],ymm3[3],ymm10[6],ymm3[6],ymm10[7],ymm3[7]
	vpunpcklqdq	ymm11, ymm9, ymm4       # ymm11 = ymm9[0],ymm4[0],ymm9[2],ymm4[2]
	vpunpckhqdq	ymm4, ymm9, ymm4        # ymm4 = ymm9[1],ymm4[1],ymm9[3],ymm4[3]
	vpunpcklqdq	ymm9, ymm2, ymm5        # ymm9 = ymm2[0],ymm5[0],ymm2[2],ymm5[2]
	vpunpckhqdq	ymm2, ymm2, ymm5        # ymm2 = ymm2[1],ymm5[1],ymm2[3],ymm5[3]
	vpunpcklqdq	ymm5, ymm6, ymm8        # ymm5 = ymm6[0],ymm8[0],ymm6[2],ymm8[2]
	vpunpckhqdq	ymm6, ymm6, ymm8        # ymm6 = ymm6[1],ymm8[1],ymm6[3],ymm8[3]
	vpunpcklqdq	ymm8, ymm7, ymm10       # ymm8 = ymm7[0],ymm10[0],ymm7[2],ymm10[2]
	vpunpckhqdq	ymm7, ymm7, ymm10       # ymm7 = ymm7[1],ymm10[1],ymm7[3],ymm10[3]
	vinserti128	ymm10, ymm11, xmm5, 1
	vmovdqu	ymmword ptr [r10 + 4*r11 - 1760], ymm10
	vinserti128	ymm10, ymm4, xmm6, 1
	vmovdqu	ymmword ptr [r10 + 4*r11 - 1504], ymm10
	vinserti128	ymm10, ymm9, xmm8, 1
	vmovdqu	ymmword ptr [r10 + 4*r11 - 1248], ymm10
	vinserti128	ymm10, ymm2, xmm7, 1
	vmovdqu	ymmword ptr [r10 + 4*r11 - 992], ymm10
	vperm2i128	ymm5, ymm11, ymm5, 49   # ymm5 = ymm11[2,3],ymm5[2,3]
	vmovdqu	ymmword ptr [r10 + 4*r11 - 736], ymm5
	vperm2i128	ymm4, ymm4, ymm6, 49    # ymm4 = ymm4[2,3],ymm6[2,3]
	vmovdqu	ymmword ptr [r10 + 4*r11 - 480], ymm4
	vperm2i128	ymm4, ymm9, ymm8, 49    # ymm4 = ymm9[2,3],ymm8[2,3]
	vmovdqu	ymmword ptr [r10 + 4*r11 - 224], ymm4
	vperm2i128	ymm2, ymm2, ymm7, 49    # ymm2 = ymm2[2,3],ymm7[2,3]
	vmovdqu	ymmword ptr [r10 + 4*r11 + 32], ymm2
	sub	rbx, -128
	add	r11, 8
	cmp	r11, 24
	jb	.LBB2_2
# %bb.3:                                #   in Loop: Header=BB2_1 Depth=1
	xor	al, 1
	cmp	rcx, 24
	lea	rcx, [rcx + 8]
	jb	.LBB2_1
# %bb.4:
	lea	rsp, [rbp - 16]
	pop	rbx
	pop	r14
	pop	rbp
	vzeroupper
	ret
.Lfunc_end2:
	.size	fused_decode_avx2, .Lfunc_end2-fused_decode_avx2
                                        # -- End function
	.ident	"clang version 21.1.8"
	.section	".note.GNU-stack","",@progbits
	.addrsig
